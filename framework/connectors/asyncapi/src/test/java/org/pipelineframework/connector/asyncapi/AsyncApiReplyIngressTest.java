package org.pipelineframework.connector.asyncapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.PipelineExecutionService;
import org.pipelineframework.awaitable.AwaitCompletionCommand;
import org.pipelineframework.awaitable.AwaitCompletionDescriptor;
import org.pipelineframework.awaitable.AwaitCompletionResult;
import org.pipelineframework.awaitable.AwaitCoordinator;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.AwaitInteractionStatus;
import org.pipelineframework.awaitable.ConnectorCallbackSelection;
import org.pipelineframework.awaitable.ProviderCallbackAdmissionSupport;
import org.pipelineframework.awaitable.ProviderCallbackIngressHandler;
import org.pipelineframework.awaitable.ProviderCallbackResource;
import org.pipelineframework.connector.CommandDispatchIdentity;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorCallbackContext;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ProviderCallbackActor;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;
import org.pipelineframework.connector.ProviderCallbackAuthenticator;

class AsyncApiReplyIngressTest {
    private static final String SHA = "f".repeat(64);

    public record RiskRequest(String orderId) {}
    public record RiskDecision(boolean approved, String reason) {}
    public static class TestAuthenticator implements ProviderCallbackAuthenticator {
        @Override
        public java.util.concurrent.CompletionStage<Optional<ProviderCallbackActor>> authenticate(
            ProviderCallbackAuthenticationRequest request
        ) {
            return CompletableFuture.completedFuture(Optional.of(new ProviderCallbackActor("risk-engine")));
        }
    }

    record DummyConn(String protocol, Set<String> securityCapabilities, Optional<String> defaultCloudEventsSource)
        implements AsyncApiConnection {}

    @TempDir
    Path tempDir;

    @Test
    void projectsReplyCorrelationAndOptionalAddressForHttpAndStaticBrokerChannels() {
        var reqSchema = new AsyncApiWireSchema("""
            {"type":"object","properties":{"orderId":{"type":"string"},"replyTo":{"type":"string"}},"required":["orderId","replyTo"],"additionalProperties":false}
            """);
        var replySchema = new AsyncApiWireSchema("""
            {"type":"object","properties":{"approved":{"type":"boolean"},"reason":{"type":"string"}},"required":["approved","reason"],"additionalProperties":false}
            """);
        var httpReply = new AsyncApiReplyPin(
            "risk.reply", "credit.risk.request", 1,
            "$message.header#/correlationId", Optional.of("$message.payload#/replyTo"),
            AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json",
            replySchema, "asyncapi.risk.reply", RiskDecision.class.getName(),
            AsyncApiSecurityConstraint.none(), Optional.of(202), true, SHA);
        var httpPin = new AsyncApiOperationPin(
            "credit.risk.request", 1, "RiskRequest", "Receipt", "riskReq", "riskMsg", "application/json",
            new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.of("/risk")),
            AsyncApiCloudEventsPin.none(), reqSchema, "asyncapi.risk.req", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt", AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.of(httpReply), SHA);

        var httpCtx = ConnectorCallbackContext.forHttpCallback(
            "risk.reply", URI.create("https://app.example/pipeline/callbacks/tok-1"),
            ConnectorCallbackContext.UriPolicy.HTTPS_ONLY, "corr-1", "tok-1");
        var httpPublish = AsyncApiMessageProjector.project(
            httpPin,
            AsyncApiPinnedJson.parse("{\"orderId\":\"ord-1\"}"),
            AsyncApiPinnedJson.parse("{\"orderId\":\"ord-1\"}"),
            new DummyConn("http", Set.of(), Optional.empty()),
            new AsyncApiProviderConfiguration(new ConnectionRef("risk"), Optional.empty(), Optional.empty()),
            Optional.of(new CommandDispatchIdentity("c1", "o1", "a1")),
            Optional.of(httpCtx),
            ConnectorExecutionContext.empty());
        assertEquals("tok-1", httpPublish.headers().get("correlationId"));
        var httpBody = AsyncApiPinnedJson.parse(new String(httpPublish.payloadBytes(), StandardCharsets.UTF_8));
        assertEquals("https://app.example/pipeline/callbacks/tok-1", httpBody.path("replyTo").asString());

        // Static SQS reply channel: no addressLocation and no callbackUri needed
        var sqsReqSchema = new AsyncApiWireSchema("""
            {"type":"object","properties":{"orderId":{"type":"string"}},"required":["orderId"],"additionalProperties":false}
            """);
        var sqsReply = new AsyncApiReplyPin(
            "risk.reply", "credit.risk.request", 1,
            "$message.header#/correlationId", Optional.empty(),
            AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json",
            replySchema, "asyncapi.risk.reply", RiskDecision.class.getName(),
            AsyncApiSecurityConstraint.none(), Optional.empty(), true, SHA);
        var sqsPin = new AsyncApiOperationPin(
            "credit.risk.request", 1, "RiskRequest", "Receipt", "riskReq", "riskMsg", "application/json",
            new AsyncApiChannelBindingPin("sqs", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), sqsReqSchema, "asyncapi.risk.req", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt", AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.of(sqsReply), SHA);

        var brokerCtx = ConnectorCallbackContext.forMessageReply("risk.reply", "corr-2", "tok-2", Optional.empty());
        var sqsPublish = AsyncApiMessageProjector.project(
            sqsPin,
            AsyncApiPinnedJson.parse("{\"orderId\":\"ord-2\"}"),
            AsyncApiPinnedJson.parse("{\"orderId\":\"ord-2\"}"),
            new DummyConn("sqs", Set.of(), Optional.empty()),
            new AsyncApiProviderConfiguration(new ConnectionRef("risk-sqs"), Optional.empty(), Optional.empty()),
            Optional.of(new CommandDispatchIdentity("c2", "o2", "a2")),
            Optional.of(brokerCtx),
            ConnectorExecutionContext.empty());
        assertEquals("tok-2", sqsPublish.headers().get("correlationId"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void admitsCloudEventsAndPlainJsonHttpRepliesThroughSharedProviderCallbackResource() throws Exception {
        var reqSchema = new AsyncApiWireSchema("{\"type\":\"object\",\"properties\":{\"orderId\":{\"type\":\"string\"}}}");
        var replySchema = new AsyncApiWireSchema("""
            {"type":"object","properties":{"approved":{"type":"boolean"},"reason":{"type":"string"}},"required":["approved","reason"],"additionalProperties":false}
            """);
        var reply = new AsyncApiReplyPin(
            "risk.reply", "credit.risk.request", 1,
            "$message.header#/correlationId", Optional.empty(),
            AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json",
            replySchema, "asyncapi.risk.reply", RiskDecision.class.getName(),
            new AsyncApiSecurityConstraint(List.of(new AsyncApiSecurityRequirement("hmac", "httpApiKey", List.of()))),
            Optional.of(202), true, SHA);
        var op = new AsyncApiOperationPin(
            "credit.risk.request", 1, "RiskRequest", "Receipt", "riskReq", "riskMsg", "application/json",
            new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.of("/risk")),
            AsyncApiCloudEventsPin.none(), reqSchema, "asyncapi.risk.req", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt", AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.of(reply), SHA);

        Path meta = tempDir.resolve("META-INF/pipeline");
        Files.createDirectories(meta);
        Files.writeString(meta.resolve("asyncapi-operations.json"), new AsyncApiOperationCatalog(List.of(op)).json());
        Files.writeString(meta.resolve("asyncapi-operation-bindings.json"), new AsyncApiOperationBindingCatalog(List.of(
            new AsyncApiOperationRepresentationBinding("asyncapi.risk.req", AsyncApiRepresentationMode.DIRECT, Optional.empty(), Optional.empty(), SHA),
            new AsyncApiOperationRepresentationBinding("asyncapi.receipt", AsyncApiRepresentationMode.DIRECT, Optional.empty(), Optional.empty(), SHA),
            new AsyncApiOperationRepresentationBinding("asyncapi.risk.reply", AsyncApiRepresentationMode.DIRECT, Optional.empty(), Optional.empty(), SHA)
        )).json());
        var opDescriptor = new org.pipelineframework.connector.ConnectorOperationDescriptor(
            op.operation(), ConnectorOperationKind.COMMAND, op.majorVersion(), Optional.empty(),
            Optional.of(op.commandCapabilities()), Optional.empty(), Optional.empty(),
            Optional.of(new org.pipelineframework.connector.ConnectorOperationTypeContract(
                op.inputType(), Optional.of(op.outputType()))),
            List.of(reply.descriptor()));
        var providerArtifact = new org.pipelineframework.connector.ConnectorProviderArtifactDescriptor(
            new org.pipelineframework.connector.ConnectorProviderDescriptor(
                AsyncApiConnector.PROVIDER_ID,
                new org.pipelineframework.connector.ConnectorProviderVersion(1, 0),
                Optional.empty()),
            List.of(opDescriptor), List.of());
        Files.writeString(meta.resolve("connector-providers.json"),
            org.pipelineframework.connector.ConnectorProviderArtifacts.json(
                org.pipelineframework.connector.ConnectorProviderArtifacts.manifestFromArtifacts(List.of(providerArtifact))));

        AwaitCoordinator coordinator = mock(AwaitCoordinator.class);
        PipelineExecutionService executions = mock(PipelineExecutionService.class);
        Instance<ProviderCallbackAuthenticator> authenticators = mock(Instance.class);
        Instance<TestAuthenticator> selectedAuth = mock(Instance.class);
        TestAuthenticator authenticator = mock(TestAuthenticator.class);
        when(authenticators.select(TestAuthenticator.class)).thenReturn(selectedAuth);
        when(selectedAuth.get()).thenReturn(authenticator);

        var record = mock(AwaitInteractionRecord.class);
        when(record.status()).thenReturn(AwaitInteractionStatus.DISPATCHED);
        when(record.tenantId()).thenReturn("t1");
        when(record.interactionId()).thenReturn("i1");
        when(record.correlationId()).thenReturn("corr-1");
        var descriptor = mock(AwaitCompletionDescriptor.class);
        when(descriptor.transportOutputType()).thenReturn(RiskDecision.class.getName());
        when(descriptor.callback()).thenReturn(Optional.of(new ConnectorCallbackSelection(
            ConnectorBindingName.of("events"),
            new ConnectorOperationIdentity(AsyncApiConnector.PROVIDER_ID, "credit.risk.request", ConnectorOperationKind.COMMAND, 1),
            1, reply.descriptor(), Optional.of("app.Endpoint"), TestAuthenticator.class.getName())));
        when(coordinator.resolveCallback(anyString(), anyLong())).thenReturn(Uni.createFrom().item(record));
        when(coordinator.callbackDescriptor(record)).thenReturn(descriptor);

        var admission = new ProviderCallbackAdmissionSupport(coordinator, executions, authenticators);
        var asyncHandler = new AsyncApiProviderCallbackIngressHandler(admission);
        Instance<ProviderCallbackIngressHandler> handlers = mock(Instance.class);
        when(handlers.stream()).thenAnswer(ignored -> java.util.stream.Stream.of(asyncHandler));
        var resource = new ProviderCallbackResource(coordinator, handlers);

        var capturedCommand = new AtomicReference<AwaitCompletionCommand>();
        when(executions.completeAwaitInteraction(any())).thenAnswer(inv -> {
            capturedCommand.set(inv.getArgument(0));
            return Uni.createFrom().item(new AwaitCompletionResult(record, false));
        });

        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try (var loader = new URLClassLoader(new URL[]{tempDir.toUri().toURL()}, original)) {
            Thread.currentThread().setContextClassLoader(loader);

            // 1. Unauthenticated reply rejected with 400
            when(authenticator.authenticate(any())).thenReturn(CompletableFuture.completedFuture(Optional.empty()));
            HttpHeaders headers = mock(HttpHeaders.class);
            when(headers.getMediaType()).thenReturn(MediaType.valueOf("application/cloudevents+json"));
            when(headers.getRequestHeaders()).thenReturn(new MultivaluedHashMap<>());
            var rejected = resource.complete("tok-1", headers, new ByteArrayInputStream("{}".getBytes(StandardCharsets.UTF_8)))
                .await().atMost(Duration.ofSeconds(5));
            assertEquals(400, rejected.getStatus());
            verifyNoInteractions(executions);

            // 2. Authenticated structured CloudEvents reply unwraps data, validates schema, maps, and completes
            when(authenticator.authenticate(any())).thenReturn(CompletableFuture.completedFuture(
                Optional.of(new ProviderCallbackActor("risk-engine"))));
            String cloudEvent = """
                {"specversion":"1.0","id":"ce-1","type":"com.acme.risk.reply","source":"urn:risk","data":{"approved":true,"reason":"score-ok"}}
                """;
            var accepted = resource.complete("tok-1", headers, new ByteArrayInputStream(cloudEvent.getBytes(StandardCharsets.UTF_8)))
                .await().atMost(Duration.ofSeconds(5));
            assertEquals(202, accepted.getStatus());
            assertEquals(new RiskDecision(true, "score-ok"), capturedCommand.get().responsePayload());
            assertEquals("asyncapi-reply:risk.reply", capturedCommand.get().idempotencyKey());
            assertTrue(capturedCommand.get().actor().equals("risk-engine"));
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    @Test
    void decodesTildeHeaderPointersRejectsCloudEventsCollisionsAndPreservesPlainJsonObjects() {
        var reqSchema = new AsyncApiWireSchema("{\"type\":\"object\",\"properties\":{\"orderId\":{\"type\":\"string\"}}}");
        var replySchema = new AsyncApiWireSchema("""
            {"type":"object","properties":{"approved":{"type":"boolean"},"reason":{"type":"string"}},"required":["approved","reason"],"additionalProperties":false}
            """);
        // 1. ~0 header pointer decodes to '~' in projector; ~1 is rejected because '/' is invalid in headers
        var tildeReply = new AsyncApiReplyPin(
            "risk.reply", "credit.risk.request", 1,
            "$message.header#/x~0token", Optional.empty(),
            AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json",
            replySchema, "asyncapi.risk.reply", RiskDecision.class.getName(),
            AsyncApiSecurityConstraint.none(), Optional.empty(), true, SHA);
        assertEquals(Optional.of("x~token"), tildeReply.headerCorrelationName());
        var tildePin = new AsyncApiOperationPin(
            "credit.risk.request", 1, "RiskRequest", "Receipt", "riskReq", "riskMsg", "application/json",
            new AsyncApiChannelBindingPin("sqs", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), reqSchema, "asyncapi.risk.req", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt", AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.of(tildeReply), SHA);
        var projected = AsyncApiMessageProjector.project(
            tildePin,
            AsyncApiPinnedJson.parse("{\"orderId\":\"ord-3\"}"),
            AsyncApiPinnedJson.parse("{\"orderId\":\"ord-3\"}"),
            new DummyConn("sqs", Set.of(), Optional.empty()),
            new AsyncApiProviderConfiguration(new ConnectionRef("risk-sqs"), Optional.empty(), Optional.empty()),
            Optional.of(new CommandDispatchIdentity("c3", "o3", "a3")),
            Optional.of(ConnectorCallbackContext.forMessageReply("risk.reply", "corr-3", "tok-3", Optional.empty())),
            ConnectorExecutionContext.empty());
        assertEquals("tok-3", projected.headers().get("x~token"));

        assertThrows(IllegalArgumentException.class, () -> new AsyncApiReplyPin(
            "risk.reply", "credit.risk.request", 1,
            "$message.header#/x~1token", Optional.empty(),
            AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json",
            replySchema, "asyncapi.risk.reply", RiskDecision.class.getName(),
            AsyncApiSecurityConstraint.none(), Optional.empty(), true, SHA));

        // 2. BINARY CloudEvents framing cannot collide with reply correlation header ce-id
        var collidingReply = new AsyncApiReplyPin(
            "risk.reply", "credit.risk.request", 1,
            "$message.header#/ce-id", Optional.empty(),
            AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json",
            replySchema, "asyncapi.risk.reply", RiskDecision.class.getName(),
            AsyncApiSecurityConstraint.none(), Optional.empty(), true, SHA);
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiOperationPin(
            "credit.risk.request", 1, "RiskRequest", "Receipt", "riskReq", "riskMsg", "application/json",
            new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.of("/risk")),
            new AsyncApiCloudEventsPin(AsyncApiCloudEventsPin.Mode.BINARY, Optional.of("1.0"),
                Optional.of("com.acme.risk"), Optional.of("urn:acme"), Optional.empty()),
            reqSchema, "asyncapi.risk.req", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt", AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.of(collidingReply), SHA));

        // 3. Plain JSON object with CloudEvents-like property names is NOT unwrapped unless explicitly framed
        var plainJson = AsyncApiPinnedJson.parse(
            "{\"specversion\":\"domain-v1\",\"type\":\"report\",\"source\":\"sensor\",\"id\":\"1\",\"data\":{}}");
        assertEquals(plainJson, AsyncApiProviderCallbackIngressHandler.unwrapPayload(plainJson, false));
        assertEquals(AsyncApiPinnedJson.parse("{}"), AsyncApiProviderCallbackIngressHandler.unwrapPayload(plainJson, true));
    }
}
