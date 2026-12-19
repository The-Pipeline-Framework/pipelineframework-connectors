package org.pipelineframework.connector.asyncapi.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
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
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ProviderCallbackActor;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;
import org.pipelineframework.connector.ProviderCallbackAuthenticator;
import org.pipelineframework.connector.asyncapi.AsyncApiAckPin;
import org.pipelineframework.connector.asyncapi.AsyncApiChannelBindingPin;
import org.pipelineframework.connector.asyncapi.AsyncApiCloudEventsPin;
import org.pipelineframework.connector.asyncapi.AsyncApiConnector;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationBindingCatalog;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationCatalog;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationPin;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationRepresentationBinding;
import org.pipelineframework.connector.asyncapi.AsyncApiReplyAdmissionService;
import org.pipelineframework.connector.asyncapi.AsyncApiReplyDisposition;
import org.pipelineframework.connector.asyncapi.AsyncApiReplyPin;
import org.pipelineframework.connector.asyncapi.AsyncApiRepresentationMode;
import org.pipelineframework.connector.asyncapi.AsyncApiSecurityConstraint;
import org.pipelineframework.connector.asyncapi.AsyncApiSecurityRequirement;
import org.pipelineframework.connector.asyncapi.AsyncApiWireSchema;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;

class AwsSqsAsyncApiReplyAdapterTest {
    private static final String SHA = "a".repeat(64);

    public record RiskDecision(boolean approved, String score) {}

    public static class SqsReplyAuthenticator implements ProviderCallbackAuthenticator {
        @Override
        public java.util.concurrent.CompletionStage<Optional<ProviderCallbackActor>> authenticate(
            ProviderCallbackAuthenticationRequest request
        ) {
            return CompletableFuture.completedFuture(Optional.of(new ProviderCallbackActor("sqs-sender")));
        }
    }

    @TempDir
    Path tempDir;

    @Test
    @SuppressWarnings("unchecked")
    void admitsSqsReplyMessageUsingPinnedCorrelationHeaderAndMapsDispositionsHonestly() throws Exception {
        var reqSchema = new AsyncApiWireSchema("{\"type\":\"object\",\"properties\":{\"orderId\":{\"type\":\"string\"}}}");
        var replySchema = new AsyncApiWireSchema("""
            {"type":"object","properties":{"approved":{"type":"boolean"},"score":{"type":"string"}},"required":["approved","score"],"additionalProperties":false}
            """);
        var reply = new AsyncApiReplyPin(
            "risk.reply", "credit.risk.request", 1,
            "$message.header#/correlationId", Optional.empty(),
            AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json",
            replySchema, "asyncapi.risk.reply", RiskDecision.class.getName(),
            new AsyncApiSecurityConstraint(List.of(new AsyncApiSecurityRequirement("awsIam", "awsIam", List.of()))),
            Optional.empty(), true, SHA);
        var op = new AsyncApiOperationPin(
            "credit.risk.request", 1, "RiskRequest", "Receipt", "riskReq", "riskMsg", "application/json",
            new AsyncApiChannelBindingPin("sqs", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()),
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
        Instance<SqsReplyAuthenticator> selectedAuth = mock(Instance.class);
        SqsReplyAuthenticator authenticator = mock(SqsReplyAuthenticator.class);
        when(authenticators.select(SqsReplyAuthenticator.class)).thenReturn(selectedAuth);
        when(selectedAuth.get()).thenReturn(authenticator);

        var record = mock(AwaitInteractionRecord.class);
        when(record.status()).thenReturn(AwaitInteractionStatus.DISPATCHED);
        when(record.tenantId()).thenReturn("tenant-1");
        when(record.interactionId()).thenReturn("inter-1");
        when(record.correlationId()).thenReturn("corr-1");
        var descriptor = mock(AwaitCompletionDescriptor.class);
        when(descriptor.transportOutputType()).thenReturn(RiskDecision.class.getName());
        when(descriptor.callback()).thenReturn(Optional.of(new ConnectorCallbackSelection(
            ConnectorBindingName.of("events"),
            new ConnectorOperationIdentity(AsyncApiConnector.PROVIDER_ID, "credit.risk.request", ConnectorOperationKind.COMMAND, 1),
            1, reply.descriptor(), Optional.empty(), SqsReplyAuthenticator.class.getName())));
        when(coordinator.resolveCallback(eq("signed-sqs-token"), anyLong())).thenReturn(Uni.createFrom().item(record));
        when(coordinator.callbackDescriptor(record)).thenReturn(descriptor);

        var capturedAuthReq = new AtomicReference<ProviderCallbackAuthenticationRequest>();
        when(authenticator.authenticate(any())).thenAnswer(inv -> {
            capturedAuthReq.set(inv.getArgument(0));
            return CompletableFuture.completedFuture(Optional.of(new ProviderCallbackActor("aws-risk-worker")));
        });
        var capturedCmd = new AtomicReference<AwaitCompletionCommand>();
        when(executions.completeAwaitInteraction(any())).thenAnswer(inv -> {
            capturedCmd.set(inv.getArgument(0));
            return Uni.createFrom().item(new AwaitCompletionResult(record, false));
        });

        var admission = new ProviderCallbackAdmissionSupport(coordinator, executions, authenticators);
        var adapter = new AwsSqsAsyncApiReplyAdapter(new AsyncApiReplyAdmissionService(admission));

        try (var loader = new URLClassLoader(new URL[]{tempDir.toUri().toURL()}, getClass().getClassLoader())) {
            Message msg = Message.builder()
                .body("{\"approved\":true,\"score\":\"A+\"}")
                .messageAttributes(Map.of(
                    "correlationId", MessageAttributeValue.builder().dataType("String").stringValue("signed-sqs-token").build()))
                .build();

            var disposition = adapter.handleMessage("credit.risk.request", 1, msg, loader)
                .await().atMost(Duration.ofSeconds(5));
            assertEquals(AsyncApiReplyDisposition.ACKNOWLEDGE, disposition);
            assertEquals("MESSAGE", capturedAuthReq.get().method());
            assertEquals("BROKER_ATTRIBUTE", capturedAuthReq.get().security().getFirst().targets().getFirst().location());
            assertEquals(new RiskDecision(true, "A+"), capturedCmd.get().responsePayload());
            assertEquals("signed-sqs-token", capturedCmd.get().resumeToken());

            // Missing correlation header rejects without hitting coordinator
            Message missingHeader = Message.builder().body("{\"approved\":true,\"score\":\"A+\"}").build();
            assertEquals(AsyncApiReplyDisposition.REJECT,
                adapter.handleMessage("credit.risk.request", 1, missingHeader, loader)
                    .await().atMost(Duration.ofSeconds(5)));

            // Transient completion failure returns RETRY
            when(executions.completeAwaitInteraction(any()))
                .thenReturn(Uni.createFrom().failure(new IllegalStateException("dynamo throttled")));
            assertEquals(AsyncApiReplyDisposition.RETRY,
                adapter.handleMessage("credit.risk.request", 1, msg, loader)
                    .await().atMost(Duration.ofSeconds(5)));
        }
    }
}
