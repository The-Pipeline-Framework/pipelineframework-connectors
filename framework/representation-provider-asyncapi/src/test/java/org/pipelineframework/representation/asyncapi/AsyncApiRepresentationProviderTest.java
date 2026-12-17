package org.pipelineframework.representation.asyncapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.asyncapi.AsyncApiAckPin;
import org.pipelineframework.connector.asyncapi.AsyncApiChannelBindingPin;
import org.pipelineframework.connector.asyncapi.AsyncApiCloudEventsPin;
import org.pipelineframework.connector.asyncapi.AsyncApiIdempotencyKeyPin;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationCatalog;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationPin;
import org.pipelineframework.connector.asyncapi.AsyncApiSecurityConstraint;
import org.pipelineframework.connector.asyncapi.AsyncApiWireSchema;
import org.pipelineframework.representation.spi.CanonicalType;
import org.pipelineframework.representation.spi.CanonicalTypeShape;
import org.pipelineframework.representation.spi.OperationBoundaryRequest;
import org.pipelineframework.representation.spi.OperationProviderGenerationRequest;
import org.pipelineframework.representation.spi.OperationRepresentationRequest;
import org.pipelineframework.representation.spi.OperationRepresentationRole;
import org.pipelineframework.representation.spi.RepresentationMappingRequest;

class AsyncApiRepresentationProviderTest {
    private static final String SHA = "b".repeat(64);

    @Test
    void resolvesDirectAndGeneratedOptionsWhileExcludingRuntimeSuppliedPaths() {
        var wire = new AsyncApiWireSchema("""
            {"additionalProperties":false,"properties":{"idempotencyKey":{"type":"string"},"orderId":{"type":"string"}},"required":["idempotencyKey","orderId"],"type":"object"}
            """);
        var pin = new AsyncApiOperationPin(
            "order.created", 1, "OrderCreated", "PublishReceipt", "orderEvents", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("sqs", Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), wire, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.PAYLOAD_POINTER,
                Optional.of("/idempotencyKey"), AsyncApiIdempotencyKeyPin.Guarantee.CONSUMER_PROPAGATED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);

        var provider = new AsyncApiRepresentationProvider(new AsyncApiOperationCatalog(List.of(pin)));
        assertTrue(provider.supportsOperationProvider("asyncapi.client", 1));

        var input = new CanonicalType("OrderCreated", "com.acme.OrderCreated", CanonicalTypeShape.RECORD);
        var output = new CanonicalType("PublishReceipt", "com.acme.PublishReceipt", CanonicalTypeShape.RECORD);
        var boundary = new OperationBoundaryRequest("b1", "asyncapi.client", 1, "order.created", "tpf:command", 1,
            input, output);
        var claim = provider.claimOperation(boundary).orElseThrow();
        assertEquals(List.of("/idempotencyKey"), claim.request().runtimeSuppliedPaths());

        // Direct mapping succeeds because runtime-supplied /idempotencyKey is excluded from authorable wire schema.
        String canonicalInput = """
            {"additionalProperties":false,"properties":{"orderId":{"type":"string"}},"required":["orderId"],"type":"object"}
            """;
        var direct = provider.resolveOperation(new OperationRepresentationRequest(
            boundary, claim, OperationRepresentationRole.REQUEST, input, canonicalInput, claim.request(), Optional.empty()))
            .orElseThrow();
        assertEquals("DIRECT", direct.mode());
        assertTrue(direct.canonicalSchemaFingerprint().isPresent());

        // Mismatched receipt without mapping fails closed.
        String canonicalReceipt = """
            {"additionalProperties":false,"properties":{"accepted":{"type":"boolean"},"messageId":{"type":"string"}},"required":["accepted","messageId"],"type":"object"}
            """;
        var responseWire = claim.responses().getFirst();
        assertThrows(IllegalStateException.class, () -> provider.resolveOperation(new OperationRepresentationRequest(
            boundary, claim, OperationRepresentationRole.RESPONSE, output, canonicalReceipt, responseWire, Optional.empty())));

        // Generated options mapping succeeds and emits Java mapper + binding catalog.
        var authored = new RepresentationMappingRequest("asyncapi.publish.receipt", output, Optional.empty(), Optional.empty(),
            Map.of("fields", Map.of("messageId", "brokerMessageId", "accepted", "accepted")));
        var generated = provider.resolveOperation(new OperationRepresentationRequest(
            boundary, claim, OperationRepresentationRole.RESPONSE, output, canonicalReceipt, responseWire, Optional.of(authored)))
            .orElseThrow();
        assertEquals("GENERATED", generated.mode());
        var artifacts = provider.describeOperationArtifacts(new OperationProviderGenerationRequest(List.of(direct, generated)));
        assertEquals(2, artifacts.size());
        assertTrue(artifacts.stream().anyMatch(a -> a.logicalPath().equals("META-INF/pipeline/asyncapi-operation-bindings.json")));
    }

    @Test
    void removeAnnotationsPreservesRealSchemaPropertiesNamedTitleAndDescription() {
        String canonical = """
            {"type":"object","title":"Document","properties":{
              "title":{"type":"string","description":"Human title"},
              "description":{"type":"string"}
            },"required":["title","description"],"additionalProperties":false}
            """;
        String wireSameWithDifferentAnnotations = """
            {"type":"object","description":"Wire doc","examples":[{"title":"a","description":"b"}],"properties":{
              "title":{"type":"string","title":"Wire Title"},
              "description":{"type":"string","examples":["hello"]}
            },"required":["title","description"],"additionalProperties":false}
            """;
        String wireMismatchedDescriptionType = """
            {"type":"object","properties":{
              "title":{"type":"string"},
              "description":{"type":"integer"}
            },"required":["title","description"],"additionalProperties":false}
            """;
        assertTrue(AsyncApiSchemaCompatibility.equivalent(canonical, wireSameWithDifferentAnnotations));
        org.junit.jupiter.api.Assertions.assertFalse(
            AsyncApiSchemaCompatibility.equivalent(canonical, wireMismatchedDescriptionType));
    }
}
