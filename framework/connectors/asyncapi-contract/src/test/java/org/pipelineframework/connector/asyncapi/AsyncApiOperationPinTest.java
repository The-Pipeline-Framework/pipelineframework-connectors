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
}
