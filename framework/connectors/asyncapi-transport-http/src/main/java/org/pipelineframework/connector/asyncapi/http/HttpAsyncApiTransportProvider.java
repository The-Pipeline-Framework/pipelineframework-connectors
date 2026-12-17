package org.pipelineframework.connector.asyncapi.http;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

import jakarta.enterprise.context.ApplicationScoped;
import org.pipelineframework.connector.CommandReference;
import org.pipelineframework.connector.CommandReferencePurpose;
import org.pipelineframework.connector.asyncapi.AsyncApiProtocol;
import org.pipelineframework.connector.asyncapi.AsyncApiPublishRequest;
import org.pipelineframework.connector.asyncapi.AsyncApiPublishResult;
import org.pipelineframework.connector.asyncapi.AsyncApiSecurityRequirement;
import org.pipelineframework.connector.asyncapi.AsyncApiTransportProvider;
import org.pipelineframework.connector.http.HttpAuthorizationMaterial;
import org.pipelineframework.connector.http.HttpAuthorizationRequest;
import org.pipelineframework.connector.http.HttpAuthorizationTarget;
import org.pipelineframework.connector.http.HttpClientConnection;
import org.pipelineframework.connector.http.HttpParameterLocation;
import org.pipelineframework.connector.http.HttpSecurityConstraint;
import org.pipelineframework.connector.http.HttpSecurityRequirement;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Lean HTTP and CloudEvents webhook transport provider reusing HttpClientConnection and JDK HttpClient. */
@ApplicationScoped
public final class HttpAsyncApiTransportProvider implements AsyncApiTransportProvider<AsyncApiHttpConnection> {

    @Override
    public Set<String> supportedProtocols() {
        return Set.of(AsyncApiProtocol.HTTP);
    }

    @Override
    public Class<AsyncApiHttpConnection> connectionType() {
        return AsyncApiHttpConnection.class;
    }

    @Override
    public CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<AsyncApiHttpConnection> request) {
        HttpClientConnection http = request.connection().httpConnection();
        if (http.client().followRedirects() != HttpClient.Redirect.NEVER) {
            return CompletableFuture.completedStage(
                new AsyncApiPublishResult.TerminalFailure("asyncapi-http-redirects-disallowed"));
        }
        try {
            resolveTargetUri(http.baseUri(), request.pin().channelBinding().relativePathTemplate(), Map.of());
        } catch (RuntimeException invalid) {
            return CompletableFuture.completedStage(new AsyncApiPublishResult.TerminalFailure("asyncapi-http-invalid-uri"));
        }
        HttpSecurityConstraint httpConstraint;
        try {
            httpConstraint = toHttpSecurityConstraint(request.pin().security().requirements());
        } catch (RuntimeException invalid) {
            return CompletableFuture.completedStage(
                new AsyncApiPublishResult.TerminalFailure("asyncapi-http-authorization-failed"));
        }
        return authorize(request, http, httpConstraint)
            .handle((material, authFailure) -> {
                if (authFailure != null || material == null) {
                    return CompletableFuture.<AsyncApiPublishResult>completedStage(
                        new AsyncApiPublishResult.TerminalFailure("asyncapi-http-authorization-failed"));
                }
                try {
                    material.requireAllowedBy(httpConstraint);
                } catch (RuntimeException disallowed) {
                    return CompletableFuture.<AsyncApiPublishResult>completedStage(
                        new AsyncApiPublishResult.TerminalFailure("asyncapi-http-authorization-failed"));
                }
                HttpRequest httpRequest;
                try {
                    URI targetUri = resolveTargetUri(http.baseUri(),
                        request.pin().channelBinding().relativePathTemplate(), material.query());
                    Map<String, List<String>> headers = mergeHeaders(request, material);
                    HttpRequest.Builder builder = HttpRequest.newBuilder(targetUri)
                        .timeout(request.sendTimeout())
                        .POST(HttpRequest.BodyPublishers.ofByteArray(request.payloadBytes()));
                    headers.forEach((name, values) -> values.forEach(value -> builder.header(name, value)));
                    httpRequest = builder.build();
                } catch (RuntimeException invalid) {
                    return CompletableFuture.<AsyncApiPublishResult>completedStage(
                        new AsyncApiPublishResult.TerminalFailure("asyncapi-http-invalid-request"));
                }
                CompletionStage<HttpResponse<byte[]>> sent;
                try {
                    sent = http.client().sendAsync(httpRequest, boundedBodyHandler(request.maxResponseBytes()));
                } catch (RuntimeException notStarted) {
                    return CompletableFuture.<AsyncApiPublishResult>completedStage(
                        new AsyncApiPublishResult.RetryableFailure("asyncapi-http-dispatch-not-started"));
                }
                return sent.handle((response, failure) -> {
                    if (failure != null || response == null) {
                        return new AsyncApiPublishResult.Ambiguous("asyncapi-http-dispatch-ambiguous");
                    }
                    if (!sameOrigin(http.baseUri(), response.uri())) {
                        return new AsyncApiPublishResult.Ambiguous("asyncapi-http-cross-origin-response");
                    }
                    return classifyResponse(request, response);
                });
            }).thenCompose(stage -> stage);
    }

    private static HttpSecurityConstraint toHttpSecurityConstraint(List<AsyncApiSecurityRequirement> requirements) {
        List<HttpSecurityRequirement> mapped = new ArrayList<>();
        for (AsyncApiSecurityRequirement req : requirements) {
            List<HttpAuthorizationTarget> targets = switch (req.type()) {
                case "httpApiKey" -> {
                    String location = req.in().orElseThrow(() ->
                        new IllegalArgumentException("httpApiKey security requirement must declare in and name"));
                    String name = req.name().orElseThrow(() ->
                        new IllegalArgumentException("httpApiKey security requirement must declare in and name"));
                    HttpParameterLocation paramLocation = switch (location) {
                        case "header" -> HttpParameterLocation.HEADER;
                        case "query" -> HttpParameterLocation.QUERY;
                        case "cookie" -> HttpParameterLocation.COOKIE;
                        default -> throw new IllegalArgumentException("unsupported httpApiKey location: " + location);
                    };
                    yield List.of(new HttpAuthorizationTarget(paramLocation, name));
                }
                case "http", "oauth2", "openIdConnect" ->
                    List.of(new HttpAuthorizationTarget(HttpParameterLocation.HEADER, "Authorization"));
                default -> List.of();
            };
            mapped.add(new HttpSecurityRequirement(req.scheme(), req.scopes(), targets));
        }
        return new HttpSecurityConstraint(mapped);
    }

    private static CompletionStage<HttpAuthorizationMaterial> authorize(
        AsyncApiPublishRequest<AsyncApiHttpConnection> request,
        HttpClientConnection http,
        HttpSecurityConstraint httpConstraint
    ) {
        if (httpConstraint.requirements().isEmpty()) {
            return CompletableFuture.completedStage(HttpAuthorizationMaterial.none());
        }
        try {
            return Objects.requireNonNull(http.authorizationProvider().authorize(
                new HttpAuthorizationRequest(http.baseUri(), request.pin().operation(), httpConstraint,
                    request.executionContext())), "HTTP authorization provider returned a null stage");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedStage(failure);
        }
    }

    private static Map<String, List<String>> mergeHeaders(
        AsyncApiPublishRequest<AsyncApiHttpConnection> request,
        HttpAuthorizationMaterial material
    ) {
        Map<String, List<String>> headers = new LinkedHashMap<>();
        putHeader(headers, "Content-Type", List.of(request.contentType()));
        request.headers().forEach((name, value) -> putHeader(headers, name, List.of(value)));
        material.headers().forEach((name, values) -> putHeader(headers, name, values));
        if (!material.cookies().isEmpty()) {
            List<String> cookiePairs = new ArrayList<>();
            material.cookies().forEach((name, values) -> values.forEach(value -> {
                validateCookieToken(name, "cookie name");
                validateCookieValue(value);
                cookiePairs.add(name + "=" + value);
            }));
            putHeader(headers, "Cookie", List.of(String.join("; ", cookiePairs)));
        }
        return headers;
    }

    private static void validateCookieToken(String value, String label) {
        if (!value.matches("[!#$%&'*+.^_`|~0-9A-Za-z-]{1,128}")) {
            throw new IllegalArgumentException("invalid AsyncAPI HTTP " + label + ": " + value);
        }
    }

    private static void validateCookieValue(String value) {
        if (!value.matches("[\\x21\\x23-\\x2B\\x2D-\\x3A\\x3C-\\x5B\\x5D-\\x7E]+")) {
            throw new IllegalArgumentException("AsyncAPI HTTP authorization cookie value contains disallowed RFC 6265 characters");
        }
    }

    private static void putHeader(Map<String, List<String>> headers, String name, List<String> values) {
        boolean collides = headers.keySet().stream().anyMatch(existing -> existing.equalsIgnoreCase(name));
        if (collides) {
            throw new IllegalArgumentException("AsyncAPI HTTP header collision: " + name);
        }
        headers.put(name, values);
    }

    private static AsyncApiPublishResult classifyResponse(
        AsyncApiPublishRequest<AsyncApiHttpConnection> request,
        HttpResponse<byte[]> response
    ) {
        int status = response.statusCode();
        if (status >= 200 && status < 300) {
            String messageId = response.headers().firstValue("X-Message-Id")
                .or(() -> response.headers().firstValue("X-Request-Id"))
                .or(() -> java.util.Optional.ofNullable(request.headers().get("ce-id")))
                .filter(v -> !v.isBlank())
                .orElse("http-" + status);
            ObjectNode receipt = JsonNodeFactory.instance.objectNode();
            receipt.put("accepted", true);
            receipt.put("brokerMessageId", messageId);
            return new AsyncApiPublishResult.Accepted(
                receipt,
                request.pin().acknowledgement().confirmation(),
                List.of(new CommandReference(
                    AsyncApiPublishResult.BROKER_MESSAGE_REFERENCE_KIND,
                    messageId,
                    CommandReferencePurpose.RECONCILIATION)));
        }
        if (status == 408) {
            return new AsyncApiPublishResult.Ambiguous("asyncapi-http-status-408");
        }
        if (status == 429 || status == 503) {
            return new AsyncApiPublishResult.RetryableFailure("asyncapi-http-status-" + status);
        }
        if (status >= 400 && status < 500) {
            return new AsyncApiPublishResult.TerminalFailure("asyncapi-http-status-" + status);
        }
        return new AsyncApiPublishResult.Ambiguous("asyncapi-http-status-" + status);
    }

    private static URI resolveTargetUri(
        URI baseUri,
        java.util.Optional<String> relativePath,
        Map<String, List<String>> authQuery
    ) {
        if (baseUri.getQuery() != null || baseUri.getFragment() != null) {
            throw new IllegalArgumentException("AsyncAPI HTTP baseUri must not contain a query or fragment");
        }
        String base = baseUri.toASCIIString();
        String path;
        if (relativePath.isPresent()) {
            while (base.endsWith("/")) base = base.substring(0, base.length() - 1);
            path = relativePath.orElseThrow();
        } else {
            path = "";
        }
        List<String> queryPairs = new ArrayList<>();
        authQuery.forEach((name, values) -> values.forEach(value ->
            queryPairs.add(encodeComponent(name) + "=" + encodeComponent(value))));
        String querySuffix = queryPairs.isEmpty() ? "" : "?" + String.join("&", queryPairs);
        URI target = URI.create(base + path + querySuffix).normalize();
        if (!sameOrigin(baseUri, target) || target.getPath().contains("/../") || target.getPath().endsWith("/..")) {
            throw new IllegalArgumentException("AsyncAPI HTTP target escaped host base origin");
        }
        return target;
    }

    private static String encodeComponent(String value) {
        StringBuilder encoded = new StringBuilder();
        for (byte b : value.getBytes(StandardCharsets.UTF_8)) {
            int unsigned = b & 0xFF;
            if ((unsigned >= 'A' && unsigned <= 'Z') || (unsigned >= 'a' && unsigned <= 'z')
                || (unsigned >= '0' && unsigned <= '9')
                || unsigned == '-' || unsigned == '.' || unsigned == '_' || unsigned == '~') {
                encoded.append((char) unsigned);
            } else {
                encoded.append(String.format(Locale.ROOT, "%%%02X", unsigned));
            }
        }
        return encoded.toString();
    }

    private static boolean sameOrigin(URI left, URI right) {
        if (left == null || right == null) return false;
        return left.getScheme().equalsIgnoreCase(right.getScheme())
            && left.getHost().equalsIgnoreCase(right.getHost())
            && effectivePort(left) == effectivePort(right);
    }

    private static int effectivePort(URI uri) {
        if (uri.getPort() > 0) return uri.getPort();
        return "https".equals(uri.getScheme().toLowerCase(Locale.ROOT)) ? 443 : 80;
    }

    private static HttpResponse.BodyHandler<byte[]> boundedBodyHandler(int maximumBytes) {
        return responseInfo -> new HttpResponse.BodySubscriber<>() {
            private final CompletableFuture<byte[]> body = new CompletableFuture<>();
            private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            private final AtomicBoolean complete = new AtomicBoolean();
            private Flow.Subscription subscription;

            @Override public CompletionStage<byte[]> getBody() { return body; }

            @Override public void onSubscribe(Flow.Subscription sub) {
                this.subscription = sub;
                sub.request(1);
            }

            @Override public void onNext(List<ByteBuffer> items) {
                if (complete.get()) return;
                for (ByteBuffer item : items) {
                    int remaining = item.remaining();
                    if (remaining > maximumBytes - buffer.size()) {
                        if (complete.compareAndSet(false, true)) {
                            subscription.cancel();
                            body.completeExceptionally(new IllegalStateException("HTTP response exceeds size bound"));
                        }
                        return;
                    }
                    byte[] chunk = new byte[remaining];
                    item.get(chunk);
                    buffer.writeBytes(chunk);
                }
                subscription.request(1);
            }

            @Override public void onError(Throwable throwable) {
                if (complete.compareAndSet(false, true)) body.completeExceptionally(throwable);
            }

            @Override public void onComplete() {
                if (complete.compareAndSet(false, true)) body.complete(buffer.toByteArray());
            }
        };
    }
}
