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
