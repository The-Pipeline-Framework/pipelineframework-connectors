package org.pipelineframework.connector.stripe;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import tools.jackson.databind.JsonNode;
import org.pipelineframework.connector.CommandConfirmation;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandOutcome;
import org.pipelineframework.connector.CommandReference;
import org.pipelineframework.connector.CommandReferencePurpose;
import org.pipelineframework.connector.QueryOutcome;

/**
 * Direct async {@link java.net.http.HttpClient} wire boundary for the Stripe REST API.
 * Performs zero private retries; classifies HTTP and transport outcomes honestly into TPF
 * {@link CommandOutcome} and {@link QueryOutcome} values without exposing secrets.
 */
final class StripeWireClient {
    private static final String USER_AGENT = "pipelineframework-stripe-connector/1.0";
    static final String REF_STRIPE_REQUEST = "stripe.request";
    static final int DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024;

    private StripeWireClient() {
    }

    record RawResponse(int statusCode, String body, Optional<String> requestId, Optional<String> shouldRetry) {
        boolean is2xx() {
            return statusCode >= 200 && statusCode < 300;
        }

        List<CommandReference> requestReferences() {
            return requestId
                .filter(id -> id.matches("[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}"))
                .map(id -> List.of(new CommandReference(REF_STRIPE_REQUEST, id, CommandReferencePurpose.CORRELATION)))
                .orElse(List.of());
        }
    }

    static CompletionStage<RawResponse> get(
        AuthenticatedStripeConnection connection,
        String path,
        Map<String, String> queryParams,
        Duration timeout
    ) {
        String encodedQuery = StripeWireCodec.encodeForm(queryParams);
        URI uri = URI.create(connection.baseUri() + path + (encodedQuery.isEmpty() ? "" : "?" + encodedQuery));
        HttpRequest.Builder builder = baseRequest(connection, uri, timeout).GET();
        return send(connection, builder.build(), timeout);
    }

    static CompletionStage<RawResponse> postForm(
        AuthenticatedStripeConnection connection,
        String path,
        Map<String, String> formParams,
        Optional<String> idempotencyKey,
        Duration timeout
    ) {
        URI uri = URI.create(connection.baseUri() + path);
        String body = StripeWireCodec.encodeForm(formParams);
        HttpRequest.Builder builder = baseRequest(connection, uri, timeout)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .POST(HttpRequest.BodyPublishers.ofString(body));
        idempotencyKey.ifPresent(key -> builder.header("Idempotency-Key", key));
        return send(connection, builder.build(), timeout);
    }

    static CompletionStage<RawResponse> deleteForm(
        AuthenticatedStripeConnection connection,
        String path,
        Map<String, String> formParams,
        Optional<String> idempotencyKey,
        Duration timeout
    ) {
        URI uri = URI.create(connection.baseUri() + path);
        String encoded = StripeWireCodec.encodeForm(formParams);
        URI targetUri = encoded.isEmpty() ? uri : URI.create(uri + "?" + encoded);
        HttpRequest.Builder builder = baseRequest(connection, targetUri, timeout).DELETE();
        idempotencyKey.ifPresent(key -> builder.header("Idempotency-Key", key));
        return send(connection, builder.build(), timeout);
    }

    private static HttpRequest.Builder baseRequest(
        AuthenticatedStripeConnection connection,
        URI uri,
        Duration timeout
    ) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
            .timeout(timeout)
            .header("Authorization", "Bearer " + connection.apiKey().reveal())
            .header("Accept", "application/json")
            .header("User-Agent", USER_AGENT);
        connection.stripeVersion().ifPresent(version -> builder.header("Stripe-Version", version));
        return builder;
    }

    private static CompletionStage<RawResponse> send(
        AuthenticatedStripeConnection connection,
        HttpRequest request,
        Duration timeout
    ) {
        return send(connection, request, timeout, DEFAULT_MAX_RESPONSE_BYTES);
    }

    static CompletionStage<RawResponse> send(
        AuthenticatedStripeConnection connection,
        HttpRequest request,
        Duration timeout,
        int maxResponseBytes
    ) {
        CompletableFuture<HttpResponse<byte[]>> httpFuture = connection.httpClient()
            .sendAsync(request, new BoundedBodyHandler(maxResponseBytes));
        CompletableFuture<RawResponse> bounded = httpFuture
            .thenApply(response -> new RawResponse(
                response.statusCode(),
                new String(response.body(), StandardCharsets.UTF_8),
                response.headers().firstValue("Request-Id"),
                response.headers().firstValue("Stripe-Should-Retry")))
            .orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
        bounded.whenComplete((ignored, error) -> {
            if (error != null) {
                httpFuture.cancel(true);
            }
        });
        return bounded;
    }

    private static final class BoundedBodyHandler implements HttpResponse.BodyHandler<byte[]> {
        private final int maxBytes;

        private BoundedBodyHandler(int maxBytes) {
            if (maxBytes < 1) {
                throw new IllegalArgumentException("maxBytes must be positive");
            }
            this.maxBytes = maxBytes;
        }

        @Override
        public HttpResponse.BodySubscriber<byte[]> apply(HttpResponse.ResponseInfo responseInfo) {
            Objects.requireNonNull(responseInfo, "Stripe HTTP response info must not be null");
            return new BoundedBodySubscriber(maxBytes);
        }
    }

    private static final class BoundedBodySubscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final int maxBytes;
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private final AtomicBoolean done = new AtomicBoolean();
        private Flow.Subscription subscription;

        private BoundedBodySubscriber(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return body;
        }

        @Override
        public void onSubscribe(Flow.Subscription value) {
            subscription = Objects.requireNonNull(value, "Stripe HTTP body subscription must not be null");
            subscription.request(1);
        }

        @Override
        public void onNext(List<ByteBuffer> items) {
            if (done.get()) return;
            try {
                for (ByteBuffer item : items) {
                    int remaining = item.remaining();
                    if (remaining > maxBytes - buffer.size()) {
                        fail(new IllegalStateException("Stripe response exceeds maximum allowed size of " + maxBytes + " bytes"));
                        return;
                    }
                    byte[] chunk = new byte[remaining];
                    item.get(chunk);
                    buffer.writeBytes(chunk);
                }
                subscription.request(1);
            } catch (RuntimeException failure) {
                fail(failure);
            }
        }

        @Override
        public void onError(Throwable throwable) {
            if (done.compareAndSet(false, true)) {
                body.completeExceptionally(throwable);
            }
        }

        @Override
        public void onComplete() {
            if (done.compareAndSet(false, true)) {
                body.complete(buffer.toByteArray());
            }
        }

        private void fail(RuntimeException failure) {
            if (done.compareAndSet(false, true)) {
                subscription.cancel();
                body.completeExceptionally(failure);
            }
        }
    }

    static <O> CommandOutcome<O> classifyCommandError(RawResponse response) {
        List<CommandReference> refs = response.requestReferences();
        int status = response.statusCode();
        String stripeErrorType = extractStripeErrorType(response.body());
        if (status == 401) {
            return new CommandOutcome.TerminalFailure<>("stripe-auth-failed", refs);
        }
        if (status == 403) {
            return new CommandOutcome.TerminalFailure<>("stripe-forbidden", refs);
        }
        if (status == 409 && "true".equalsIgnoreCase(response.shouldRetry().orElse(""))) {
            return new CommandOutcome.Ambiguous<>("stripe-idempotency-in-progress", refs);
        }
        if (status == 409 || "idempotency_error".equals(stripeErrorType)) {
            return new CommandOutcome.TerminalFailure<>("stripe-idempotency-conflict", refs);
        }
        if (status == 402 || "card_error".equals(stripeErrorType)) {
            return new CommandOutcome.TerminalFailure<>("stripe-card-error", refs);
        }
        if (status == 404) {
            return new CommandOutcome.TerminalFailure<>("stripe-not-found", refs);
        }
        if (status == 429) {
            return new CommandOutcome.RetryableFailure<>("stripe-rate-limited", refs);
        }
        if (status >= 400 && status < 500) {
            return new CommandOutcome.TerminalFailure<>("stripe-invalid-request", refs);
        }
        // Any 5xx after write submission leaves external state uncertain -> explicit Ambiguous outcome.
        return new CommandOutcome.Ambiguous<>("stripe-upstream-5xx", refs);
    }

    static <O> CommandOutcome<O> classifyCommandException(Throwable throwable) {
        Throwable root = unwrap(throwable);
        if (root instanceof HttpTimeoutException || root instanceof TimeoutException) {
            return new CommandOutcome.Ambiguous<>("stripe-transport-timeout", List.of());
        }
        if (root instanceof IllegalArgumentException) {
            return new CommandOutcome.TerminalFailure<>("stripe-invalid-request", List.of());
        }
        if (root instanceof org.pipelineframework.connector.ConnectionResolutionException) {
            return new CommandOutcome.TerminalFailure<>("stripe-connection-unavailable", List.of());
        }
        return new CommandOutcome.Ambiguous<>("stripe-transport-ambiguous", List.of());
    }

    static <O> QueryOutcome<O> classifyQueryError(RawResponse response, boolean treat404AsNotFound) {
        int status = response.statusCode();
        if (status == 404 && treat404AsNotFound) {
            return new QueryOutcome.NotFound<>("stripe-not-found");
        }
        if (status == 401 || status == 403) {
            return new QueryOutcome.AuthenticationRequired<>(status == 401 ? "stripe-auth-failed" : "stripe-forbidden");
        }
        if (status == 429) {
            return new QueryOutcome.TemporarilyUnavailable<>("stripe-rate-limited");
        }
        if (status >= 500) {
            return new QueryOutcome.TemporarilyUnavailable<>("stripe-upstream-5xx");
        }
        return new QueryOutcome.TerminalFailure<>("stripe-invalid-request");
    }

    static <O> QueryOutcome<O> classifyQueryException(Throwable throwable) {
        Throwable root = unwrap(throwable);
        if (root instanceof HttpTimeoutException || root instanceof TimeoutException) {
            return new QueryOutcome.TemporarilyUnavailable<>("stripe-transport-timeout");
        }
        if (root instanceof org.pipelineframework.connector.ConnectionResolutionException) {
            return new QueryOutcome.AuthenticationRequired<>("stripe-connection-unavailable");
        }
        if (root instanceof IllegalArgumentException) {
            return new QueryOutcome.TerminalFailure<>("stripe-invalid-request");
        }
        return new QueryOutcome.TemporarilyUnavailable<>("stripe-transport-error");
    }

    static <O> CommandOutcome.Succeeded<O> succeeded(
        O output,
        String resourceRefKind,
        String resourceId,
        RawResponse response
    ) {
        List<CommandReference> refs = new ArrayList<>();
        if (resourceRefKind != null && resourceId != null && !resourceId.isBlank()) {
            refs.add(new CommandReference(resourceRefKind, resourceId, CommandReferencePurpose.CORRELATION));
        }
        refs.addAll(response.requestReferences());
        return new CommandOutcome.Succeeded<>(
            output,
            new CommandConfirmation(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, false),
            refs);
    }

    static Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String extractStripeErrorType(String body) {
        try {
            JsonNode root = StripeWireCodec.readJson(body);
            return StripeWireCodec.text(root.path("error"), "type");
        } catch (RuntimeException ignored) {
            return null;
        }
    }
}
