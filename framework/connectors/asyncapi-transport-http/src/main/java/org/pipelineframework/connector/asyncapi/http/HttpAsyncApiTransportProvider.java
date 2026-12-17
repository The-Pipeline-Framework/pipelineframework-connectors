package org.pipelineframework.connector.asyncapi.http;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Locale;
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
        URI targetUri;
        try {
            targetUri = resolveTargetUri(http.baseUri(), request.pin().channelBinding().relativePathTemplate());
        } catch (RuntimeException invalid) {
            return CompletableFuture.completedStage(new AsyncApiPublishResult.TerminalFailure("asyncapi-http-invalid-uri"));
        }
        return authorize(request, http)
            .handle((material, authFailure) -> {
                if (authFailure != null || material == null) {
                    return CompletableFuture.<AsyncApiPublishResult>completedStage(
                        new AsyncApiPublishResult.TerminalFailure("asyncapi-http-authorization-failed"));
                }
                HttpRequest httpRequest;
                try {
                    HttpRequest.Builder builder = HttpRequest.newBuilder(targetUri)
                        .timeout(request.sendTimeout())
                        .header("Content-Type", request.contentType())
                        .POST(HttpRequest.BodyPublishers.ofByteArray(request.payloadBytes()));
                    request.headers().forEach(builder::header);
                    material.headers().forEach((name, values) -> values.forEach(value -> builder.header(name, value)));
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

    private static CompletionStage<HttpAuthorizationMaterial> authorize(
        AsyncApiPublishRequest<AsyncApiHttpConnection> request,
        HttpClientConnection http
    ) {
        List<AsyncApiSecurityRequirement> requirements = request.pin().security().requirements();
        if (requirements.isEmpty()) {
            return CompletableFuture.completedStage(HttpAuthorizationMaterial.none());
        }
        HttpSecurityConstraint httpConstraint = new HttpSecurityConstraint(requirements.stream()
            .map(req -> new HttpSecurityRequirement(req.scheme(), req.scopes(), List.of(
                new HttpAuthorizationTarget(HttpParameterLocation.HEADER, "Authorization"))))
            .toList());
        try {
            return Objects.requireNonNull(http.authorizationProvider().authorize(
                new HttpAuthorizationRequest(http.baseUri(), request.pin().operation(), httpConstraint,
                    request.executionContext())), "HTTP authorization provider returned a null stage");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedStage(failure);
        }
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
        if (status == 429 || status == 503) {
            return new AsyncApiPublishResult.RetryableFailure("asyncapi-http-status-" + status);
        }
        if (status >= 400 && status < 500) {
            return new AsyncApiPublishResult.TerminalFailure("asyncapi-http-status-" + status);
        }
        return new AsyncApiPublishResult.Ambiguous("asyncapi-http-status-" + status);
    }

    private static URI resolveTargetUri(URI baseUri, java.util.Optional<String> relativePath) {
        if (relativePath.isEmpty()) return baseUri;
        String base = baseUri.toASCIIString();
        while (base.endsWith("/")) base = base.substring(0, base.length() - 1);
        URI target = URI.create(base + relativePath.orElseThrow());
        if (!sameOrigin(baseUri, target)) {
            throw new IllegalArgumentException("AsyncAPI HTTP target escaped host base origin");
        }
        return target;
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
