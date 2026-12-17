package org.pipelineframework.connector.asyncapi.maven;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.pipelineframework.connector.importer.ContractAcquisition;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/** Offline, bounded resolution of a local AsyncAPI 3.0.0 document closure. */
final class AsyncApiContractClosure {
    private static final int MAX_DOCUMENTS = 64;
    private static final long MAX_BYTES = 16L * 1024 * 1024;
    private static final int MAX_REFERENCE_DEPTH = 32;
    private static final ObjectMapper YAML = YAMLMapper.builder().build();
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    private AsyncApiContractClosure() {
    }

    static Resolved load(Path snapshot) throws IOException {
        Path root = Objects.requireNonNull(snapshot, "AsyncAPI snapshot must not be null").toAbsolutePath().normalize();
        if (!Files.isRegularFile(root)) {
            throw new IllegalArgumentException("AsyncAPI snapshot does not exist: " + root);
        }
        Map<Path, byte[]> rawDocuments = new LinkedHashMap<>();
        Map<Path, JsonNode> parsedDocuments = new LinkedHashMap<>();
        collect(root.getParent(), root, 0, rawDocuments, parsedDocuments, new LinkedHashSet<>());
        long totalBytes = rawDocuments.values().stream().mapToLong(bytes -> bytes.length).sum();
        if (totalBytes > MAX_BYTES) {
            throw new IllegalArgumentException("AsyncAPI reference closure exceeds byte limit");
        }
        JsonNode rootNode = parsedDocuments.get(root);
        if (rootNode == null || !rootNode.isObject()) {
            throw new IllegalArgumentException("AsyncAPI root document must be an object");
        }
        String version = requiredText(rootNode, "asyncapi");
        if (!"3.0.0".equals(version)) {
            throw new IllegalArgumentException(
                "unsupported AsyncAPI version " + version + "; supported version is 3.0.0");
        }
        AcquisitionEvidence acquisition = acquisition(root);
        return new Resolved(root, version, sha256(rawDocuments.get(root)), digest(root.getParent(), rawDocuments),
            acquisition.rootSha256(), acquisition.closureSha256(), List.copyOf(rawDocuments.keySet()),
            Map.copyOf(parsedDocuments), rootNode);
    }

    private static void collect(
        Path contractRoot,
        Path document,
        int depth,
        Map<Path, byte[]> rawDocuments,
        Map<Path, JsonNode> parsedDocuments,
        Set<Path> active
    ) throws IOException {
        if (depth > MAX_REFERENCE_DEPTH) {
            throw new IllegalArgumentException("AsyncAPI reference depth exceeds limit");
        }
        Path checked = document.toAbsolutePath().normalize();
        if (!checked.startsWith(contractRoot)) {
            throw new IllegalArgumentException("AsyncAPI reference escapes the configured contract root: " + document);
        }
        if (active.contains(checked)) {
            throw new IllegalArgumentException("AsyncAPI external reference closure contains a cycle at " + checked);
        }
        if (rawDocuments.containsKey(checked)) return;
        if (rawDocuments.size() >= MAX_DOCUMENTS) {
            throw new IllegalArgumentException("AsyncAPI reference closure exceeds document limit");
        }
        byte[] bytes = Files.readAllBytes(checked);
        if (bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("AsyncAPI document exceeds byte limit: " + checked);
        }
        JsonNode node = YAML.readTree(bytes);
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI referenced document must be an object: " + checked);
        }
        rawDocuments.put(checked, bytes);
        parsedDocuments.put(checked, node);
        active.add(checked);
        List<String> references = new ArrayList<>();
        collectReferences(node, references);
        for (String reference : references.stream().sorted().toList()) {
            String resource = reference.split("#", 2)[0];
            if (resource.isBlank()) continue;
            URI uri = URI.create(resource);
            if (uri.isAbsolute() || uri.getAuthority() != null || resource.contains("://")) {
                throw new IllegalArgumentException(
                    "offline AsyncAPI import rejects external URI reference; acquire and rewrite it first: " + reference);
            }
            collect(contractRoot, checked.getParent().resolve(resource), depth + 1, rawDocuments, parsedDocuments, active);
        }
        active.remove(checked);
    }

    private static void collectReferences(JsonNode node, List<String> references) {
        if (node.isObject()) {
            node.properties().forEach(entry -> {
                if ("$ref".equals(entry.getKey()) && entry.getValue().isString()) {
                    references.add(entry.getValue().textValue());
                } else {
                    collectReferences(entry.getValue(), references);
                }
            });
        } else if (node.isArray()) {
            node.forEach(child -> collectReferences(child, references));
        }
    }

    private static String digest(Path root, Map<Path, byte[]> documents) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            documents.entrySet().stream()
                .sorted(Comparator.comparing(entry -> root.relativize(entry.getKey()).toString()))
                .forEach(entry -> {
                    digest.update(root.relativize(entry.getKey()).toString().replace('\\', '/')
                        .getBytes(StandardCharsets.UTF_8));
                    digest.update((byte) 0);
                    digest.update(entry.getValue());
                    digest.update((byte) 0);
                });
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static String sha256(byte[] content) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static String requiredText(JsonNode node, String field) {
        String value = node.path(field).asString("").trim();
        if (value.isEmpty()) throw new IllegalArgumentException("AsyncAPI document requires '" + field + "'");
        return value;
    }

    private static AcquisitionEvidence acquisition(Path root) throws IOException {
        Path manifest = ContractAcquisition.manifest(root);
        if (!Files.isRegularFile(manifest)) return new AcquisitionEvidence("", "");
        JsonNode node = JSON.readTree(Files.readAllBytes(manifest));
        String rootDigest = digestField(node, "rootSha256");
        String closureDigest = digestField(node, "originalClosureSha256");
        JsonNode documents = node.path("documents");
        if (!documents.isArray() || documents.isEmpty() || documents.size() > MAX_DOCUMENTS) {
            throw new IllegalArgumentException("AsyncAPI acquisition manifest has an invalid document list");
        }
        for (JsonNode document : documents) {
            digestField(document, "sha256");
            String localPath = requiredText(document, "localPath");
            Path local = root.getParent().resolve(localPath).normalize();
            if (!local.startsWith(root.getParent()) || !Files.isRegularFile(local)) {
                throw new IllegalArgumentException("AsyncAPI acquisition manifest references a missing local document");
            }
        }
        return new AcquisitionEvidence(rootDigest, closureDigest);
    }

    private static String digestField(JsonNode node, String field) {
        String value = requiredText(node, field).toLowerCase(Locale.ROOT);
        if (!value.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("AsyncAPI acquisition manifest " + field + " must be SHA-256");
        }
        return value;
    }

    record Resolved(
        Path root,
        String version,
        String rootDigest,
        String digest,
        String acquiredRootDigest,
        String acquiredClosureDigest,
        List<Path> documents,
        Map<Path, JsonNode> parsedDocuments,
        JsonNode rootNode
    ) {
        /** Resolves local JSON pointers and cross-file $ref targets into a detached node tree. */
        JsonNode resolveFully(JsonNode node, Path ownerDocument) {
            return resolveNode(node, ownerDocument, 0, new LinkedHashSet<>());
        }

        /** Resolves a single $ref node (if present) and returns both its target node and owning document. */
        RefTarget dereference(JsonNode node, Path ownerDocument) {
            return dereference(node, ownerDocument, 0, new LinkedHashSet<>());
        }

        private RefTarget dereference(JsonNode node, Path ownerDocument, int depth, Set<String> active) {
            if (depth > MAX_REFERENCE_DEPTH) {
                throw new IllegalArgumentException("AsyncAPI $ref resolution exceeded depth limit");
            }
            if (node == null || !node.isObject() || !node.path("$ref").isString()) {
                return new RefTarget(node, ownerDocument);
            }
            String ref = node.path("$ref").textValue();
            String[] split = ref.split("#", 2);
            Path targetDoc = split[0].isBlank()
                ? ownerDocument
                : ownerDocument.getParent().resolve(split[0]).toAbsolutePath().normalize();
            JsonNode docRoot = parsedDocuments.get(targetDoc);
            if (docRoot == null) {
                throw new IllegalArgumentException("AsyncAPI $ref target document is outside closure: " + ref);
            }
            String pointer = split.length == 2 ? split[1] : "";
            String key = targetDoc + "#" + pointer;
            if (!active.add(key)) {
                throw new IllegalArgumentException("AsyncAPI $ref contains a cycle at " + ref);
            }
            JsonNode target = followPointer(docRoot, pointer, ref);
            RefTarget resolved = dereference(target, targetDoc, depth + 1, active);
            active.remove(key);
            return resolved;
        }

        private JsonNode resolveNode(JsonNode node, Path ownerDocument, int depth, Set<String> active) {
            if (depth > MAX_REFERENCE_DEPTH) {
                throw new IllegalArgumentException("AsyncAPI schema $ref depth exceeds limit");
            }
            Objects.requireNonNull(node, "AsyncAPI schema node must not be null");
            if (node.isObject()) {
                if (node.path("$ref").isString()) {
                    String ref = node.path("$ref").textValue();
                    String[] split = ref.split("#", 2);
                    Path targetDoc = split[0].isBlank()
                        ? ownerDocument
                        : ownerDocument.getParent().resolve(split[0]).toAbsolutePath().normalize();
                    JsonNode docRoot = parsedDocuments.get(targetDoc);
                    if (docRoot == null) {
                        throw new IllegalArgumentException("AsyncAPI $ref target document is outside closure: " + ref);
                    }
                    String pointer = split.length == 2 ? split[1] : "";
                    String key = targetDoc + "#" + pointer;
                    if (!active.add(key)) {
                        throw new IllegalArgumentException("AsyncAPI recursive $ref is unsupported in bounded wire schemas: " + ref);
                    }
                    JsonNode target = followPointer(docRoot, pointer, ref);
                    JsonNode resolved = resolveNode(target, targetDoc, depth + 1, active);
                    active.remove(key);
                    return resolved;
                }
                ObjectNode copy = JSON.createObjectNode();
                node.properties().forEach(entry ->
                    copy.set(entry.getKey(), resolveNode(entry.getValue(), ownerDocument, depth + 1, active)));
                return copy;
            }
            if (node.isArray()) {
                ArrayNode copy = JSON.createArrayNode();
                node.forEach(item -> copy.add(resolveNode(item, ownerDocument, depth + 1, active)));
                return copy;
            }
            return node.deepCopy();
        }

        private static JsonNode followPointer(JsonNode root, String pointer, String originalRef) {
            if (pointer.isEmpty()) return root;
            if (!pointer.startsWith("/")) {
                throw new IllegalArgumentException("AsyncAPI $ref fragment must be a JSON Pointer: " + originalRef);
            }
            JsonNode current = root;
            for (String segment : pointer.substring(1).split("/", -1)) {
                String decoded = segment.replace("~1", "/").replace("~0", "~");
                if (current.isObject() && current.has(decoded)) {
                    current = current.get(decoded);
                } else {
                    throw new IllegalArgumentException("AsyncAPI $ref pointer target not found: " + originalRef);
                }
            }
            return current;
        }
    }

    record RefTarget(JsonNode node, Path document) {
    }

    private record AcquisitionEvidence(String rootSha256, String closureSha256) {
    }
}
