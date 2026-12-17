package org.pipelineframework.connector.importer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ContractAcquisitionTest {

    @TempDir
    Path tempDir;

    @Test
    void acquiresClosureRewritesRelativeRefsAndWritesProvenanceManifest() throws Exception {
        URI root = URI.create("https://specs.example.com/asyncapi/orders.yaml");
        URI schema = URI.create("https://schemas.example.com/common/order.yaml");
        Map<URI, byte[]> remote = Map.of(
            root,
            """
            asyncapi: 3.0.0
            info:
              title: Orders
              version: 1.0.0
            components:
              schemas:
                Order:
                  $ref: https://schemas.example.com/common/order.yaml#/Order
            """.getBytes(StandardCharsets.UTF_8),
            schema,
            """
            Order:
              type: object
              properties:
                orderId:
                  type: string
            """.getBytes(StandardCharsets.UTF_8));

        Path snapshot = tempDir.resolve("orders-asyncapi.yaml");
        var acquisition = ContractAcquisition.acquire(
            root, snapshot, Set.of("https://schemas.example.com"), remote::get, "AsyncAPI");

        assertEquals(root.toASCIIString(), acquisition.source());
        assertEquals(2, acquisition.documents().size());
        assertTrue(Files.exists(snapshot));
        assertTrue(Files.exists(ContractAcquisition.manifest(snapshot)));
        String rewritten = Files.readString(snapshot);
        assertTrue(rewritten.contains("orders-asyncapi.yaml.refs/"));
        assertTrue(!rewritten.contains("https://schemas.example.com"));
    }

    @Test
    void rejectsNonHttpsUnlistedOriginAndReferenceCycles() {
        Path snapshot = tempDir.resolve("bad.yaml");
        assertThrows(IllegalArgumentException.class, () -> ContractAcquisition.acquire(
            URI.create("http://insecure.example.com/spec.yaml"), snapshot, Set.of(), uri -> new byte[0], "AsyncAPI"));

        URI root = URI.create("https://specs.example.com/root.yaml");
        URI foreign = URI.create("https://untrusted.example.com/ext.yaml");
        assertThrows(IllegalArgumentException.class, () -> ContractAcquisition.acquire(
            root, snapshot, Set.of(),
            uri -> uri.equals(root)
                ? ("ref:\n  $ref: " + foreign + "\n").getBytes(StandardCharsets.UTF_8)
                : "{}".getBytes(StandardCharsets.UTF_8),
            "AsyncAPI"));

        URI a = URI.create("https://specs.example.com/a.yaml");
        URI b = URI.create("https://specs.example.com/b.yaml");
        assertThrows(IllegalArgumentException.class, () -> ContractAcquisition.acquire(
            a, snapshot, Set.of(),
            uri -> (uri.equals(a)
                ? "next:\n  $ref: b.yaml\n"
                : "back:\n  $ref: a.yaml\n").getBytes(StandardCharsets.UTF_8),
            "AsyncAPI"));
    }
}
