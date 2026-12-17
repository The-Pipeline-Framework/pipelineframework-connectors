package org.pipelineframework.connector.asyncapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.CommandMachineConfirmation;

class AsyncApiOperationPinTest {
    private static final String SHA = "a".repeat(64);
    private static final AsyncApiWireSchema PAYLOAD = new AsyncApiWireSchema("""
        {"additionalProperties":false,"properties":{"accountId":{"type":"string"},"idempotencyKey":{"type":"string"}},"required":["accountId"],"type":"object"}
        """);

    @Test
    void roundTripsCatalogAndEnforcesHonestBrokerDeduplication() {
        var sqsFifo = new AsyncApiOperationPin(
            "credit.check.request", 1, "CreditCheckRequest", "PublishReceipt",
            "creditCheckRequests", "creditCheckRequest", "application/json",
            new AsyncApiChannelBindingPin("sqs-fifo", Optional.empty(), Optional.empty(),
                Optional.of("/accountId"), Optional.empty(), Optional.empty()),
            new AsyncApiCloudEventsPin(AsyncApiCloudEventsPin.Mode.BINARY, Optional.of("1.0"),
                Optional.of("com.acme.credit.requested.v1"), Optional.of("APPLICATION_BOUND"), Optional.empty()),
            PAYLOAD, "asyncapi.credit.request.payload", Optional.empty(), Map.of(),
            new AsyncApiSecurityConstraint(List.of(new AsyncApiSecurityRequirement("awsIam", "userPassword", List.of()))),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.BROKER_DEDUPLICATION_ID,
                Optional.empty(), AsyncApiIdempotencyKeyPin.Guarantee.BROKER_ENFORCED,
                AsyncApiIdempotencyKeyPin.Transform.SHA256_HEX)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);

        assertTrue(sqsFifo.commandCapabilities().providerIdempotencySupported());
        assertEquals(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED,
            sqsFifo.commandCapabilities().maximumMachineConfirmation());

        var catalog = new AsyncApiOperationCatalog(List.of(sqsFifo));
        assertEquals(catalog, AsyncApiOperationCatalog.read(catalog.json()));

        var eventBridge = new AsyncApiOperationPin(
            "order.created.publish", 1, "OrderCreatedEvent", "PublishReceipt",
            "orderEvents", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("eventbridge", Optional.of("com.acme.orders"), Optional.of("OrderCreated"),
                Optional.empty(), Optional.empty(), Optional.empty()),
            new AsyncApiCloudEventsPin(AsyncApiCloudEventsPin.Mode.STRUCTURED, Optional.of("1.0"),
                Optional.of("com.acme.order.created.v1"), Optional.of("APPLICATION_BOUND"), Optional.empty()),
            PAYLOAD, "asyncapi.order.created.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.CLOUDEVENTS_ID,
                Optional.empty(), AsyncApiIdempotencyKeyPin.Guarantee.CONSUMER_PROPAGATED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
        assertFalse(eventBridge.commandCapabilities().providerIdempotencySupported());
    }

    @Test
    void rejectsDishonestBrokerDedupAndInvalidBindings() {
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiOperationPin(
            "order.created", 1, "OrderCreated", "PublishReceipt", "orderEvents", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("eventbridge", Optional.of("com.acme.orders"), Optional.of("OrderCreated"),
                Optional.empty(), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), PAYLOAD, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.BROKER_DEDUPLICATION_ID,
                Optional.empty(), AsyncApiIdempotencyKeyPin.Guarantee.BROKER_ENFORCED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA));

        assertThrows(IllegalArgumentException.class, () -> new AsyncApiOperationPin(
            "order.eb.binary", 1, "OrderCreated", "PublishReceipt", "orderEvents", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("eventbridge", Optional.of("com.acme.orders"), Optional.of("OrderCreated"),
                Optional.empty(), Optional.empty(), Optional.empty()),
            new AsyncApiCloudEventsPin(AsyncApiCloudEventsPin.Mode.BINARY, Optional.of("1.0"),
                Optional.of("com.acme.order.v1"), Optional.of("APPLICATION_BOUND"), Optional.empty()),
            PAYLOAD, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA));

        assertThrows(IllegalArgumentException.class, () -> new AsyncApiAckPin(
            CommandMachineConfirmation.READ_AFTER_WRITE_VERIFIED, "asyncapi.receipt",
            AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA));

        assertThrows(IllegalArgumentException.class, () -> new AsyncApiChannelBindingPin(
            "sqs-fifo", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty()));
    }

    @Test
    void computesRuntimeSuppliedPathsAndRejectsHeaderCollisions() {
        var pin = new AsyncApiOperationPin(
            "order.publish", 1, "Order", "PublishReceipt", "orders", "order", "application/json",
            new AsyncApiChannelBindingPin("sqs", Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), PAYLOAD, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.PAYLOAD_POINTER,
                Optional.of("/idempotencyKey"), AsyncApiIdempotencyKeyPin.Guarantee.CONSUMER_PROPAGATED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
        assertEquals(List.of("/idempotencyKey"), pin.runtimeSuppliedPaths());

        assertThrows(IllegalArgumentException.class, () -> new AsyncApiOperationPin(
            "order.collision", 1, "Order", "PublishReceipt", "orders", "order", "application/json",
            new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of("/events")),
            AsyncApiCloudEventsPin.none(), PAYLOAD, "asyncapi.order.payload", Optional.empty(),
            Map.of("Idempotency-Key", "accountId"),
            AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.HEADER,
                Optional.of("idempotency-key"), AsyncApiIdempotencyKeyPin.Guarantee.PROVIDER_ENFORCED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA));
    }

    @Test
    void rejectsEventBridgeHeadersPlaceholdersAndEnforcesNumericAndCallbackHardening() {
        var ebBinding = new AsyncApiChannelBindingPin("eventbridge", Optional.of("com.acme.orders"),
            Optional.of("OrderCreated"), Optional.empty(), Optional.empty(), Optional.empty());
        var ack = new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
            AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA);

        // EventBridge rejects authored headerSources
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiOperationPin(
            "order.eb.hdr", 1, "Order", "Receipt", "orders", "order", "application/json",
            ebBinding, AsyncApiCloudEventsPin.none(), PAYLOAD, "asyncapi.order.payload", Optional.empty(),
            Map.of("X-Tenant", "accountId"), AsyncApiSecurityConstraint.none(), Optional.empty(), ack,
            Optional.empty(), SHA));

        // EventBridge rejects HEADER providerIdempotencyKey
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiOperationPin(
            "order.eb.idem", 1, "Order", "Receipt", "orders", "order", "application/json",
            ebBinding, AsyncApiCloudEventsPin.none(), PAYLOAD, "asyncapi.order.payload", Optional.empty(),
            Map.of(), AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.HEADER,
                Optional.of("Idempotency-Key"), AsyncApiIdempotencyKeyPin.Guarantee.CONSUMER_PROPAGATED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            ack, Optional.empty(), SHA));

        // EventBridge rejects $message.header#/ reply pointers
        var headerReply = new AsyncApiReplyPin(
            "order.reply", "order.eb.reply", 1, "$message.header#/correlationId", Optional.empty(),
            AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json", PAYLOAD,
            "asyncapi.order.reply", "OrderReply", AsyncApiSecurityConstraint.none(), Optional.empty(), true, SHA);
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiOperationPin(
            "order.eb.reply", 1, "Order", "Receipt", "orders", "order", "application/json",
            ebBinding, AsyncApiCloudEventsPin.none(), PAYLOAD, "asyncapi.order.payload", Optional.empty(),
            Map.of(), AsyncApiSecurityConstraint.none(), Optional.empty(), ack, Optional.of(headerReply), SHA));

        // HTTP relativePathTemplate rejects unexpanded placeholders
        assertThrows(IllegalArgumentException.class, () -> new AsyncApiChannelBindingPin(
            "http", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
            Optional.of("/tenants/{tenantId}/events")));

        // JSON Schema numeric equality, mathematical integers, and high-precision BigDecimal retention
        var numericSchema = new AsyncApiWireSchema("""
            {"type":"object","properties":{
              "count":{"type":"integer"},
              "version":{"const":1},
              "tier":{"enum":[100,200]},
              "precise":{"const":9007199254740993.1}
            },"required":["count","version","tier","precise"],"additionalProperties":false}
            """);
        AsyncApiWireValueValidator.validate(AsyncApiPinnedJson.parse("""
            {"count":5.0,"version":1.0,"tier":1e2,"precise":9007199254740993.1}
            """), numericSchema);
        assertThrows(IllegalArgumentException.class, () -> AsyncApiWireValueValidator.validate(
            AsyncApiPinnedJson.parse("{\"count\":5.5,\"version\":1,\"tier\":100,\"precise\":9007199254740993.1}"),
            numericSchema));
        assertThrows(IllegalArgumentException.class, () -> AsyncApiWireValueValidator.validate(
            AsyncApiPinnedJson.parse("{\"count\":5,\"version\":1,\"tier\":100,\"precise\":9007199254740992.1}"),
            numericSchema));

        // Standalone validateCallbacks fails closed when manifest omits a reply operation or has an unpinned callback
        var sqsReplyPin = new AsyncApiOperationPin(
            "credit.req", 1, "Credit", "Receipt", "credit", "req", "application/json",
            new AsyncApiChannelBindingPin("sqs", Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), PAYLOAD, "asyncapi.credit.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(), ack,
            Optional.of(new AsyncApiReplyPin("credit.done", "credit.req", 1, "$message.header#/correlationId",
                Optional.empty(), AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN, "application/json",
                PAYLOAD, "asyncapi.credit.reply", "CreditDone", AsyncApiSecurityConstraint.none(), Optional.empty(),
                true, SHA)),
            SHA);
        var catalogWithReply = new AsyncApiOperationCatalog(List.of(sqsReplyPin));
        assertThrows(IllegalStateException.class, () -> catalogWithReply.validateCallbacks(
            new org.pipelineframework.connector.ConnectorProviderManifestCatalog(List.of())));

        var opWithCallback = new org.pipelineframework.connector.ConnectorOperationDescriptor(
            "credit.req", org.pipelineframework.connector.ConnectorOperationKind.COMMAND, 1,
            Optional.empty(), Optional.of(sqsReplyPin.commandCapabilities()), Optional.empty(), Optional.empty(),
            Optional.of(new org.pipelineframework.connector.ConnectorOperationTypeContract("Credit", Optional.of("Receipt"))),
            List.of(sqsReplyPin.reply().orElseThrow().descriptor()));
        var manifest = org.pipelineframework.connector.ConnectorProviderArtifacts.manifestFromArtifacts(List.of(
            new org.pipelineframework.connector.ConnectorProviderArtifactDescriptor(
                new org.pipelineframework.connector.ConnectorProviderDescriptor(
                    org.pipelineframework.connector.ConnectorProviderId.of("asyncapi.client"),
                    new org.pipelineframework.connector.ConnectorProviderVersion(1, 0), Optional.empty()),
                List.of(opWithCallback), List.of())));
        assertThrows(IllegalStateException.class, () -> AsyncApiOperationCatalog.empty().validateCallbacks(
            new org.pipelineframework.connector.ConnectorProviderManifestCatalog(List.of(manifest))));
    }
}
