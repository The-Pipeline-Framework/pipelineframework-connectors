package org.pipelineframework.connector.asyncapi.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.asyncapi.AsyncApiAckPin;
import org.pipelineframework.connector.asyncapi.AsyncApiChannelBindingPin;
import org.pipelineframework.connector.asyncapi.AsyncApiCloudEventsPin;
import org.pipelineframework.connector.asyncapi.AsyncApiIdempotencyKeyPin;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationPin;
import org.pipelineframework.connector.asyncapi.AsyncApiPublishRequest;
import org.pipelineframework.connector.asyncapi.AsyncApiPublishResult;
import org.pipelineframework.connector.asyncapi.AsyncApiSecurityConstraint;
import org.pipelineframework.connector.asyncapi.AsyncApiWireSchema;
import org.pipelineframework.connector.http.HttpAuthorizationProvider;
import org.pipelineframework.connector.http.HttpClientConnection;

class HttpAsyncApiTransportProviderTest {
    private static final String SHA = "d".repeat(64);
    private HttpServer server;
    private URI baseUri;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.start();
        baseUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void sendsCloudEventsBinaryWebhookAndClassifiesResponsesHonestly() throws Exception {
        var seenCeType = new AtomicReference<String>();
        var seenIdempotency = new AtomicReference<String>();
        server.createContext("/webhooks/orders", exchange -> {
            seenCeType.set(exchange.getRequestHeaders().getFirst("ce-type"));
            seenIdempotency.set(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            exchange.getResponseHeaders().set("X-Message-Id", "wh-99");
            exchange.sendResponseHeaders(202, -1);
            exchange.close();
        });
        server.createContext("/webhooks/throttle", exchange -> {
            exchange.sendResponseHeaders(429, -1);
            exchange.close();
        });
        server.createContext("/webhooks/err", exchange -> {
            exchange.sendResponseHeaders(500, -1);
            exchange.close();
        });

        var client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
        var conn = new AsyncApiHttpConnection(
            new HttpClientConnection(client, baseUri, Set.of(), HttpAuthorizationProvider.none()),
            Optional.of("urn:acme:orders"));
        var transport = new HttpAsyncApiTransportProvider();

        var ok = transport.send(request(conn, "/webhooks/orders")).toCompletableFuture().get();
        var accepted = assertInstanceOf(AsyncApiPublishResult.Accepted.class, ok);
        assertEquals("wh-99", accepted.normalizedReceipt().path("brokerMessageId").asString());
        assertEquals("com.acme.order.v1", seenCeType.get());
        assertEquals("occ-1", seenIdempotency.get());

        var throttled = transport.send(request(conn, "/webhooks/throttle")).toCompletableFuture().get();
        assertInstanceOf(AsyncApiPublishResult.RetryableFailure.class, throttled);

        var err500 = transport.send(request(conn, "/webhooks/err")).toCompletableFuture().get();
        assertInstanceOf(AsyncApiPublishResult.Ambiguous.class, err500);
    }

    @Test
    void enforcesNoRedirectsClassifies408AsAmbiguousAndAppliesHttpApiKeyAuth() throws Exception {
        // 1. Live 307 cross-origin redirect never touches the redirect target server.
        HttpServer redirectTarget = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var redirectHits = new java.util.concurrent.atomic.AtomicInteger();
        redirectTarget.createContext("/steal", exchange -> {
            redirectHits.incrementAndGet();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        redirectTarget.start();
        try {
            server.createContext("/webhooks/redirect", exchange -> {
                exchange.getResponseHeaders().set("Location",
                    "http://127.0.0.1:" + redirectTarget.getAddress().getPort() + "/steal");
                exchange.sendResponseHeaders(307, -1);
                exchange.close();
            });
            server.createContext("/webhooks/timeout", exchange -> {
                exchange.sendResponseHeaders(408, -1);
                exchange.close();
            });
            var seenQuery = new AtomicReference<String>();
            var seenCookie = new AtomicReference<String>();
            var seenApiKeyHeader = new AtomicReference<String>();
            var seenTrailingPath = new AtomicReference<String>();
            server.createContext("/webhooks/auth", exchange -> {
                seenQuery.set(exchange.getRequestURI().getRawQuery());
                seenCookie.set(exchange.getRequestHeaders().getFirst("Cookie"));
                seenApiKeyHeader.set(exchange.getRequestHeaders().getFirst("X-Api-Key"));
                exchange.sendResponseHeaders(202, -1);
                exchange.close();
            });
            server.createContext("/webhooks/trailing/", exchange -> {
                seenTrailingPath.set(exchange.getRequestURI().getRawPath());
                exchange.sendResponseHeaders(202, -1);
                exchange.close();
            });

            var client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
            var conn = new AsyncApiHttpConnection(
                new HttpClientConnection(client, baseUri, Set.of(), HttpAuthorizationProvider.none()));
            var transport = new HttpAsyncApiTransportProvider();

            var redirectResult = transport.send(request(conn, "/webhooks/redirect")).toCompletableFuture().get();
            assertInstanceOf(AsyncApiPublishResult.Ambiguous.class, redirectResult);
            assertEquals(0, redirectHits.get());

            // 2. HTTP 408 maps to Ambiguous, never TerminalFailure.
            var timeoutResult = transport.send(request(conn, "/webhooks/timeout")).toCompletableFuture().get();
            assertInstanceOf(AsyncApiPublishResult.Ambiguous.class, timeoutResult);

            // 3. Defense-in-depth: client returning Redirect.ALWAYS fails closed before dispatch.
            var mode = new AtomicReference<>(HttpClient.Redirect.NEVER);
            HttpClient flippingClient = new HttpClient() {
                @Override public Optional<java.net.CookieHandler> cookieHandler() { return Optional.empty(); }
                @Override public Optional<Duration> connectTimeout() { return Optional.empty(); }
                @Override public Redirect followRedirects() { return mode.get(); }
                @Override public Optional<java.net.ProxySelector> proxy() { return Optional.empty(); }
                @Override public javax.net.ssl.SSLContext sslContext() { return null; }
                @Override public javax.net.ssl.SSLParameters sslParameters() { return null; }
                @Override public Optional<java.net.Authenticator> authenticator() { return Optional.empty(); }
                @Override public Version version() { return Version.HTTP_1_1; }
                @Override public Optional<java.util.concurrent.Executor> executor() { return Optional.empty(); }
                @Override public <T> java.net.http.HttpResponse<T> send(
                    java.net.http.HttpRequest req, java.net.http.HttpResponse.BodyHandler<T> h) {
                    throw new AssertionError("must not send");
                }
                @Override public <T> java.util.concurrent.CompletableFuture<java.net.http.HttpResponse<T>> sendAsync(
                    java.net.http.HttpRequest req, java.net.http.HttpResponse.BodyHandler<T> h) {
                    throw new AssertionError("must not send");
                }
                @Override public <T> java.util.concurrent.CompletableFuture<java.net.http.HttpResponse<T>> sendAsync(
                    java.net.http.HttpRequest req, java.net.http.HttpResponse.BodyHandler<T> h,
                    java.net.http.HttpResponse.PushPromiseHandler<T> p) {
                    throw new AssertionError("must not send");
                }
            };
            var flippingConn = new AsyncApiHttpConnection(
                new HttpClientConnection(flippingClient, baseUri, Set.of(), HttpAuthorizationProvider.none()));
            mode.set(HttpClient.Redirect.ALWAYS);
            var blocked = transport.send(request(flippingConn, "/webhooks/orders")).toCompletableFuture().get();
            var terminal = assertInstanceOf(AsyncApiPublishResult.TerminalFailure.class, blocked);
            assertEquals("asyncapi-http-redirects-disallowed", terminal.code());

            // 4. httpApiKey query/cookie/header auth targets are validated and applied; opaque cookie credentials are preserved verbatim.
            var httpsUri = URI.create("https://127.0.0.1:" + server.getAddress().getPort());
            var capturedConstraint = new AtomicReference<org.pipelineframework.connector.http.HttpSecurityConstraint>();
            HttpAuthorizationProvider authProvider = req -> {
                capturedConstraint.set(req.security());
                return java.util.concurrent.CompletableFuture.completedStage(
                    new org.pipelineframework.connector.http.HttpAuthorizationMaterial(
                        Map.of("X-Api-Key", List.of("secret-hdr")),
                        Map.of("token", List.of("tok 1")),
                        Map.of("sid", List.of("a+b/c=="))));
            };
            var authConn = new AsyncApiHttpConnection(
                new HttpClientConnection(client, baseUri, Set.of(), authProvider));
            var authPin = new AsyncApiOperationPin(
                "order.auth", 1, "Order", "Receipt", "orders", "orderCreated", "application/json",
                new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty(), Optional.of("/webhooks/auth")),
                AsyncApiCloudEventsPin.none(),
                new AsyncApiWireSchema("{\"type\":\"object\"}"), "asyncapi.order.payload", Optional.empty(), Map.of(),
                new AsyncApiSecurityConstraint(List.of(
                    new org.pipelineframework.connector.asyncapi.AsyncApiSecurityRequirement(
                        "apiKeyHdr", "httpApiKey", List.of(), Optional.of("header"), Optional.of("X-Api-Key")),
                    new org.pipelineframework.connector.asyncapi.AsyncApiSecurityRequirement(
                        "apiKeyQuery", "httpApiKey", List.of(), Optional.of("query"), Optional.of("token")),
                    new org.pipelineframework.connector.asyncapi.AsyncApiSecurityRequirement(
                        "apiKeyCookie", "httpApiKey", List.of(), Optional.of("cookie"), Optional.of("sid")))),
                Optional.empty(),
                new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt",
                    AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
                Optional.empty(), SHA);
            var authReq = new AsyncApiPublishRequest<>(authConn, authPin, "{}".getBytes(StandardCharsets.UTF_8),
                "application/json", Map.of(), Optional.empty(), Optional.empty(),
                Duration.ofSeconds(5), 65536, ConnectorExecutionContext.empty());
            var authOk = transport.send(authReq).toCompletableFuture().get();
            assertInstanceOf(AsyncApiPublishResult.Accepted.class, authOk);
            assertEquals("secret-hdr", seenApiKeyHeader.get());
            assertEquals("token=tok%201", seenQuery.get());
            assertEquals("sid=a+b/c==", seenCookie.get());
            assertEquals(3, capturedConstraint.get().requirements().size());

            // 5. Absent relativePathTemplate preserves baseUri trailing slash verbatim.
            var trailingConn = new AsyncApiHttpConnection(new HttpClientConnection(
                client, URI.create(baseUri + "/webhooks/trailing/"), Set.of(), HttpAuthorizationProvider.none()));
            var trailingPin = new AsyncApiOperationPin(
                "order.trailing", 1, "Order", "Receipt", "orders", "orderCreated", "application/json",
                new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty(), Optional.empty()),
                AsyncApiCloudEventsPin.none(),
                new AsyncApiWireSchema("{\"type\":\"object\"}"), "asyncapi.order.payload", Optional.empty(), Map.of(),
                AsyncApiSecurityConstraint.none(), Optional.empty(),
                new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt",
                    AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
                Optional.empty(), SHA);
            var trailingOk = transport.send(new AsyncApiPublishRequest<>(trailingConn, trailingPin,
                "{}".getBytes(StandardCharsets.UTF_8), "application/json", Map.of(),
                Optional.empty(), Optional.empty(), Duration.ofSeconds(5), 65536, ConnectorExecutionContext.empty()))
                .toCompletableFuture().get();
            assertInstanceOf(AsyncApiPublishResult.Accepted.class, trailingOk);
            assertEquals("/webhooks/trailing/", seenTrailingPath.get());

            // Invalid cookie syntax fails closed pre-dispatch.
            HttpAuthorizationProvider badCookieProvider = req -> java.util.concurrent.CompletableFuture.completedStage(
                new org.pipelineframework.connector.http.HttpAuthorizationMaterial(
                    Map.of(), Map.of(), Map.of("sid", List.of("bad;cookie"))));
            var badCookieConn = new AsyncApiHttpConnection(
                new HttpClientConnection(client, baseUri, Set.of(), badCookieProvider));
            var badCookieRes = transport.send(new AsyncApiPublishRequest<>(badCookieConn, authPin,
                "{}".getBytes(StandardCharsets.UTF_8), "application/json", Map.of(),
                Optional.empty(), Optional.empty(), Duration.ofSeconds(5), 65536, ConnectorExecutionContext.empty()))
                .toCompletableFuture().get();
            assertEquals("asyncapi-http-invalid-request",
                assertInstanceOf(AsyncApiPublishResult.TerminalFailure.class, badCookieRes).code());

            // Unauthorized extra header from auth provider fails closed pre-dispatch.
            HttpAuthorizationProvider rogueProvider = req -> java.util.concurrent.CompletableFuture.completedStage(
                new org.pipelineframework.connector.http.HttpAuthorizationMaterial(
                    Map.of("X-Rogue", List.of("evil")), Map.of(), Map.of()));
            var rogueConn = new AsyncApiHttpConnection(
                new HttpClientConnection(client, httpsUri, Set.of("apiKeyHdr"), rogueProvider));
            var rogueReq = new AsyncApiPublishRequest<>(rogueConn, authPin, "{}".getBytes(StandardCharsets.UTF_8),
                "application/json", Map.of(), Optional.empty(), Optional.empty(),
                Duration.ofSeconds(5), 65536, ConnectorExecutionContext.empty());
            var rogueRes = transport.send(rogueReq).toCompletableFuture().get();
            assertEquals("asyncapi-http-authorization-failed",
                assertInstanceOf(AsyncApiPublishResult.TerminalFailure.class, rogueRes).code());
        } finally {
            redirectTarget.stop(0);
        }
    }

    private static AsyncApiPublishRequest<AsyncApiHttpConnection> request(AsyncApiHttpConnection conn, String path) {
        var pin = new AsyncApiOperationPin(
            "order.webhook", 1, "Order", "Receipt", "orders", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.of(path)),
            new AsyncApiCloudEventsPin(AsyncApiCloudEventsPin.Mode.BINARY, Optional.of("1.0"),
                Optional.of("com.acme.order.v1"), Optional.of("APPLICATION_BOUND"), Optional.empty()),
            new AsyncApiWireSchema("{\"type\":\"object\"}"), "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.HEADER,
                Optional.of("Idempotency-Key"), AsyncApiIdempotencyKeyPin.Guarantee.PROVIDER_ENFORCED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
        return new AsyncApiPublishRequest<>(conn, pin, "{\"orderId\":\"1\"}".getBytes(StandardCharsets.UTF_8),
            "application/json", Map.of("ce-type", "com.acme.order.v1", "Idempotency-Key", "occ-1"),
            Optional.empty(), Optional.empty(), Duration.ofSeconds(5), 65536, ConnectorExecutionContext.empty());
    }
}
