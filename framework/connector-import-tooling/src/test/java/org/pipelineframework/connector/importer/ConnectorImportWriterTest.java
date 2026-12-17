package org.pipelineframework.connector.importer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.connector.ConnectorOperationDescriptor;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorProviderArtifactDescriptor;
import org.pipelineframework.connector.ConnectorProviderDescriptor;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderManifestReader;
import org.pipelineframework.connector.ConnectorProviderVersion;
import tools.jackson.databind.json.JsonMapper;

class ConnectorImportWriterTest {
    @TempDir
    Path temporary;

    @Test
    void replacesOnlyTheOwningProviderAndPublishesTheManifestLast() throws Exception {
        ConnectorImportWriter.write(temporary, provider("mcp.client", "read.old"), List.of(
            new ConnectorImportResource("META-INF/pipeline/mcp-tools.json", "old")));

        ConnectorImportWriter.write(temporary, provider("http.client", "evidence.lookup"), List.of(
            new ConnectorImportResource("META-INF/pipeline/http-operations.json", "pins"),
            new ConnectorImportResource(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH,
                provenance("http.client", "evidence-api", "evidence.lookup"))));

        var manifest = ConnectorProviderManifestReader.read(Files.newInputStream(
            temporary.resolve("META-INF/pipeline/connector-providers.json")));
        assertEquals(7, manifest.schemaVersion());
        assertEquals(List.of("http.client", "mcp.client"), manifest.providers().stream()
            .map(value -> value.provider().id().value()).toList());
        assertEquals("old", Files.readString(temporary.resolve("META-INF/pipeline/mcp-tools.json")));
        assertEquals("pins", Files.readString(temporary.resolve("META-INF/pipeline/http-operations.json")));

        ConnectorImportWriter.write(temporary, provider("mcp.client", "read.new"), List.of(
            new ConnectorImportResource("META-INF/pipeline/mcp-tools.json", "new")));
        var replaced = ConnectorProviderManifestReader.read(Files.newInputStream(
            temporary.resolve("META-INF/pipeline/connector-providers.json")));
        assertEquals(List.of("read.new"), replaced.providers().stream()
            .filter(value -> value.provider().id().value().equals("mcp.client"))
            .flatMap(value -> value.operations().stream()).map(ConnectorOperationDescriptor::id).toList());
    }

    @Test
    void mergesOperationProvenanceAcrossIndependentImportersWithoutClobbering() throws Exception {
        ConnectorImportWriter.write(temporary, provider("http.client", "evidence.lookup"), List.of(
            new ConnectorImportResource("META-INF/pipeline/http-operations.json", "http-pins"),
            new ConnectorImportResource(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH,
                provenance("http.client", "evidence-api", "evidence.lookup"))));

        ConnectorImportWriter.write(temporary, provider("asyncapi.client", "order.publish"), List.of(
            new ConnectorImportResource("META-INF/pipeline/asyncapi-operations.json", "async-pins"),
            new ConnectorImportResource(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH,
                provenance("asyncapi.client", "orders-events", "order.publish"))));

        var mapper = JsonMapper.builder().build();
        var merged = mapper.readTree(Files.readString(temporary.resolve(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH)));
        assertEquals(1, merged.path("schemaVersion").asInt());
        assertEquals(2, merged.path("imports").size());
        assertEquals("asyncapi.client", merged.path("imports").get(0).path("provider").asString());
        assertEquals("http.client", merged.path("imports").get(1).path("provider").asString());

        // Refreshing http.client replaces only http.client's provenance entry and preserves asyncapi.client.
        ConnectorImportWriter.write(temporary, provider("http.client", "evidence.record"), List.of(
            new ConnectorImportResource("META-INF/pipeline/http-operations.json", "http-pins-v2"),
            new ConnectorImportResource(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH,
                provenance("http.client", "evidence-api-v2", "evidence.record"))));

        var refreshed = mapper.readTree(Files.readString(temporary.resolve(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH)));
        assertEquals(2, refreshed.path("imports").size());
        assertEquals("orders-events", refreshed.path("imports").get(0).path("importId").asString());
        assertEquals("evidence-api-v2", refreshed.path("imports").get(1).path("importId").asString());
        assertTrue(Files.readString(temporary.resolve("META-INF/pipeline/asyncapi-operations.json")).equals("async-pins"));
    }

    @Test
    void rejectsForeignProviderProvenanceEntry() throws Exception {
        ConnectorImportWriter.write(temporary, provider("http.client", "evidence.lookup"), List.of(
            new ConnectorImportResource(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH,
                provenance("http.client", "evidence-api", "evidence.lookup"))));

        assertThrows(IllegalArgumentException.class, () -> ConnectorImportWriter.write(
            temporary, provider("asyncapi.client", "order.publish"), List.of(
                new ConnectorImportResource(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH,
                    provenance("http.client", "spoofed", "evidence.lookup")))));
    }

    @Test
    void rejectsDuplicateOrEscapingPrivateResources() {
        var resource = new ConnectorImportResource("META-INF/pipeline/pins.json", "one");
        assertThrows(IllegalArgumentException.class, () -> ConnectorImportWriter.write(
            temporary, provider("http.client", "read"), List.of(resource, resource)));
        assertThrows(IllegalArgumentException.class,
            () -> new ConnectorImportResource("META-INF/pipeline/../credentials", "secret"));
    }

    private static String provenance(String provider, String importId, String operation) {
        return """
            {"imports":[{"importId":"%s","operations":[{"operation":"%s"}],"provider":"%s"}],"schemaVersion":1}
            """.formatted(importId, operation, provider);
    }

    private static ConnectorProviderArtifactDescriptor provider(String id, String operation) {
        return new ConnectorProviderArtifactDescriptor(new ConnectorProviderDescriptor(
            ConnectorProviderId.of(id), new ConnectorProviderVersion(1, 0), Optional.empty()),
            List.of(new ConnectorOperationDescriptor(operation, ConnectorOperationKind.QUERY, 1)));
    }
}
