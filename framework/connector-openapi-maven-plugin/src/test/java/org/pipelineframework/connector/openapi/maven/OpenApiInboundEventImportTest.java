package org.pipelineframework.connector.openapi.maven;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.connector.ConnectorProviderArtifacts;
import org.pipelineframework.connector.http.HttpInboundEventCatalog;

class OpenApiInboundEventImportTest {

    @TempDir
    Path tempDir;

    @Test
    void importsOpenApi31WebhookAsSchemaNineInboundEventTrigger() throws Exception {
        Path spec = tempDir.resolve("payments-webhooks.yaml");
        Files.writeString(spec, """
            openapi: 3.1.0
            info:
              title: Payments Webhooks
              version: 1.0.0
            components:
              securitySchemes:
                webhookSig:
                  type: apiKey
                  in: header
                  name: X-Webhook-Signature
            webhooks:
              paymentSettled:
                post:
                  operationId: onPaymentSettled
                  security:
                    - webhookSig: []
                  requestBody:
                    required: true
                    content:
                      application/json:
                        schema:
                          type: object
                          properties:
                            eventId:
                              type: string
                            paymentId:
                              type: string
                          required: [eventId, paymentId]
                          additionalProperties: false
                  responses:
                    '202':
                      description: Accepted
            """);

        var closure = OpenApiContractClosure.load(spec);
        var config = new OpenApiImportConfiguration();
        config.schemaVersion = 1;
        config.importId = "payments-webhooks";
        config.source = new OpenApiImportConfiguration.Source();
        config.source.snapshot = spec.toString();

        var inbound = new OpenApiImportConfiguration.InboundEventSelection();
        inbound.source = new OpenApiImportConfiguration.SourceWebhook();
        inbound.source.name = "paymentSettled";
        inbound.source.method = "POST";
        inbound.source.operationId = "onPaymentSettled";
        inbound.event = "payment.settled";
        inbound.version = 1;
        inbound.input = "PaymentSettled";
        inbound.server = "APPLICATION_BOUND";
        inbound.request = new OpenApiImportConfiguration.RequestSelection();
        inbound.request.mediaType = "application/json";
        inbound.request.representation = "http.event.payment.settled.payload";
        inbound.security = new OpenApiImportConfiguration.SecuritySelection();
        inbound.security.require = Map.of("webhookSig", List.of());
        inbound.idempotencyKey = new OpenApiImportConfiguration.InboundIdempotencyKey();
        inbound.idempotencyKey.location = "PAYLOAD_POINTER";
        inbound.idempotencyKey.target = "/eventId";
        inbound.acknowledgement = new OpenApiImportConfiguration.AcknowledgementSelection();
        inbound.acknowledgement.status = "202";
        config.inboundEvents = List.of(inbound);

        var artifacts = new OpenApiImportEngine().importContract(
            new AbstractOpenApiImportMojo.LoadedImport(tempDir.resolve("openapi-import.yaml"), config, closure));
        assertEquals(1, artifacts.provider().inboundEvents().size());
        assertEquals("payment.settled", artifacts.provider().inboundEvents().getFirst().id());
        var manifest = ConnectorProviderArtifacts.manifestFromArtifacts(List.of(artifacts.provider()));
        assertEquals(9, manifest.schemaVersion());

        var pinResource = artifacts.resources().stream()
            .filter(r -> OpenApiImportEngine.INBOUND_PIN_PATH.equals(r.path()))
            .findFirst().orElseThrow();
        var catalog = HttpInboundEventCatalog.read(pinResource.content());
        assertEquals(1, catalog.events().size());
        var pin = catalog.events().getFirst();
        assertEquals("payment.settled", pin.event());
        assertEquals("paymentSettled", pin.webhookName());
        assertEquals("/eventId", pin.idempotencyPayloadPointer().orElseThrow());
        assertEquals(202, pin.acknowledgementStatus());

        var provenance = artifacts.resources().stream()
            .filter(r -> OpenApiImportEngine.PROVENANCE_PATH.equals(r.path()))
            .findFirst().orElseThrow().content();
        assertTrue(provenance.contains("\"inboundEvents\""));
        assertTrue(provenance.contains("\"payment.settled\""));
    }
}
