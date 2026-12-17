package org.pipelineframework.connector.asyncapi.maven;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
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
import tools.jackson.databind.DeserializationFeature;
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
    private static final int MAX_MANIFEST_BYTES = 1024 * 1024;
    private static final int MAX_REFERENCE_DEPTH = 32;
    private static final int MAX_EXPANDED_NODES = 16_384;
    private static final ObjectMapper YAML = YAMLMapper.builder()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .build();
    private static final ObjectMapper JSON = JsonMapper.builder()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .build();

    private AsyncApiContractClosure() {
    }

    static Resolved load(Path snapshot) throws IOException {
        Path root = Objects.requireNonNull(snapshot, "AsyncAPI snapshot must not be null").toAbsolutePath().normalize();
        if (!Files.isRegularFile(root)) {
            throw new IllegalArgumentException("AsyncAPI snapshot does not exist: " + root);
        }
        Path contractRoot = root.getParent();
        Path realContractRoot = contractRoot.toRealPath();
        Map<Path, byte[]> rawDocuments = new LinkedHashMap<>();
        Map<Path, JsonNode> parsedDocuments = new LinkedHashMap<>();
        long[] totalBytes = {0L};
        collect(contractRoot, realContractRoot, root, 0, totalBytes, rawDocuments, parsedDocuments, new LinkedHashSet<>());
        JsonNode rootNode = parsedDocuments.get(root);
        if (rootNode == null || !rootNode.isObject()) {
            throw new IllegalArgumentException("AsyncAPI root document must be an object");
        }
        String version = requiredText(rootNode, "asyncapi");
        if (!"3.0.0".equals(version)) {
            throw new IllegalArgumentException(
                "unsupported AsyncAPI version " + version + "; supported version is 3.0.0");
        }
        AcquisitionEvidence acquisition = acquisition(root, realContractRoot);
        return new Resolved(root, version, sha256(rawDocuments.get(root)), digest(contractRoot, rawDocuments),
            acquisition.rootSha256(), acquisition.closureSha256(), List.copyOf(rawDocuments.keySet()),
            Map.copyOf(parsedDocuments), rootNode);
    }

    private static void collect(
        Path contractRoot,
        Path realContractRoot,
        Path document,
        int depth,
        long[] totalBytes,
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
        if (!Files.isRegularFile(checked)) {
            throw new IllegalArgumentException("AsyncAPI referenced document does not exist: " + checked);
        }
        Path realChecked = checked.toRealPath();
        if (!realChecked.startsWith(realContractRoot)) {
            throw new IllegalArgumentException("AsyncAPI reference escapes the configured contract root: " + document);
        }
        long remaining = MAX_BYTES - totalBytes[0];
        if (remaining <= 0 || Files.size(realChecked) > remaining) {
            throw new IllegalArgumentException("AsyncAPI reference closure exceeds byte limit: " + checked);
        }
        byte[] bytes;
        try (InputStream stream = Files.newInputStream(realChecked)) {
            int cap = (int) Math.min(remaining, Integer.MAX_VALUE - 1) + 1;
            bytes = stream.readNBytes(cap);
        }
        if (bytes.length > remaining) {
            throw new IllegalArgumentException("AsyncAPI reference closure exceeds byte limit: " + checked);
        }
        totalBytes[0] += bytes.length;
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
            collect(contractRoot, realContractRoot, checked.getParent().resolve(resource), depth + 1,
                totalBytes, rawDocuments, parsedDocuments, active);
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

    private static AcquisitionEvidence acquisition(Path root, Path realContractRoot) throws IOException {
        Path manifest = ContractAcquisition.manifest(root);
        if (!Files.isRegularFile(manifest)) return new AcquisitionEvidence("", "");
        Path realManifest = manifest.toRealPath();
        if (!realManifest.startsWith(realContractRoot)) {
            throw new IllegalArgumentException("AsyncAPI acquisition manifest escapes the configured contract root");
        }
        byte[] manifestBytes;
        try (InputStream stream = Files.newInputStream(realManifest)) {
            manifestBytes = stream.readNBytes(MAX_MANIFEST_BYTES + 1);
        }
        if (manifestBytes.length > MAX_MANIFEST_BYTES) {
            throw new IllegalArgumentException("AsyncAPI acquisition manifest exceeds byte limit");
        }
        JsonNode node = JSON.readTree(manifestBytes);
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
            if (!local.startsWith(root.getParent()) || !Files.isRegularFile(local)
                || !local.toRealPath().startsWith(realContractRoot)) {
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
            return resolveNode(node, ownerDocument, 0, new LinkedHashSet<>(), new int[] {0});
        }

        /**
         * Follows one $ref hop to its target entry without dereferencing the final node itself,
         * while traversing any intermediate $ref nodes encountered along the pointer path.
         */
        RefTarget followSingleRef(JsonNode node, Path ownerDocument) {
            if (node == null || !node.isObject() || !node.path("$ref").isString()) {
                throw new IllegalArgumentException("expected a $ref object");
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
            return followPointerTraversingIntermediateRefs(docRoot, targetDoc, pointer, ref);
        }

        private RefTarget followPointerTraversingIntermediateRefs(
            JsonNode root,
            Path rootDoc,
            String rawPointer,
            String originalRef
        ) {
            if (rawPointer.isEmpty()) return new RefTarget(root, rootDoc);
            String pointer = percentDecode(rawPointer, originalRef);
            if (!pointer.startsWith("/")) {
                throw new IllegalArgumentException("AsyncAPI $ref fragment must be a JSON Pointer: " + originalRef);
            }
            JsonNode current = root;
            Path currentDoc = rootDoc;
            String[] segments = pointer.substring(1).split("/", -1);
            for (String segment : segments) {
                if (current.isObject() && current.path("$ref").isString()) {
                    RefTarget intermediate = dereference(current, currentDoc);
                    current = intermediate.node();
                    currentDoc = intermediate.document();
                }
                String decoded = segment.replace("~1", "/").replace("~0", "~");
                if (current.isObject() && current.has(decoded)) {
                    current = current.get(decoded);
                } else if (current.isArray() && isArrayIndex(decoded)) {
                    int index = Integer.parseInt(decoded);
                    if (index >= current.size()) {
                        throw new IllegalArgumentException("AsyncAPI $ref pointer array index out of bounds: " + originalRef);
                    }
                    current = current.get(index);
                } else {
                    throw new IllegalArgumentException("AsyncAPI $ref pointer target not found: " + originalRef);
                }
            }
            return new RefTarget(current, currentDoc);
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

        private JsonNode resolveNode(
            JsonNode node,
            Path ownerDocument,
            int depth,
            Set<String> active,
            int[] expandedNodes
        ) {
            if (depth > MAX_REFERENCE_DEPTH) {
                throw new IllegalArgumentException("AsyncAPI schema $ref depth exceeds limit");
            }
            if (++expandedNodes[0] > MAX_EXPANDED_NODES) {
                throw new IllegalArgumentException("AsyncAPI schema $ref expansion exceeds node limit");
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
                    JsonNode resolved = resolveNode(target, targetDoc, depth + 1, active, expandedNodes);
                    active.remove(key);
                    return resolved;
                }
                ObjectNode copy = JSON.createObjectNode();
                node.properties().forEach(entry -> copy.set(
                    entry.getKey(),
                    resolveNode(entry.getValue(), ownerDocument, depth + 1, active, expandedNodes)));
                return copy;
            }
            if (node.isArray()) {
                ArrayNode copy = JSON.createArrayNode();
                node.forEach(item -> copy.add(resolveNode(item, ownerDocument, depth + 1, active, expandedNodes)));
                return copy;
            }
            return node.deepCopy();
        }

        private static JsonNode followPointer(JsonNode root, String rawPointer, String originalRef) {
            if (rawPointer.isEmpty()) return root;
            String pointer = percentDecode(rawPointer, originalRef);
            if (!pointer.startsWith("/")) {
                throw new IllegalArgumentException("AsyncAPI $ref fragment must be a JSON Pointer: " + originalRef);
            }
            JsonNode current = root;
            for (String segment : pointer.substring(1).split("/", -1)) {
                String decoded = segment.replace("~1", "/").replace("~0", "~");
                if (current.isObject() && current.has(decoded)) {
                    current = current.get(decoded);
                } else if (current.isArray() && isArrayIndex(decoded)) {
                    int index = Integer.parseInt(decoded);
                    if (index >= current.size()) {
                        throw new IllegalArgumentException("AsyncAPI $ref pointer array index out of bounds: " + originalRef);
                    }
                    current = current.get(index);
                } else {
                    throw new IllegalArgumentException("AsyncAPI $ref pointer target not found: " + originalRef);
                }
            }
            return current;
        }

        private static boolean isArrayIndex(String segment) {
            return "0".equals(segment) || segment.matches("[1-9][0-9]{0,8}");
        }
    }

    static String percentDecode(String input, String context) {
        if (input.indexOf('%') < 0) return input;
        ByteArrayOutputStream out = new ByteArrayOutputStream(input.length());
        for (int i = 0; i < input.length();) {
            int cp = input.codePointAt(i);
            if (cp == '%') {
                if (i + 2 >= input.length()) {
                    throw new IllegalArgumentException("malformed percent-encoding in AsyncAPI $ref: " + context);
                }
                int hi = Character.digit(input.charAt(i + 1), 16);
                int lo = Character.digit(input.charAt(i + 2), 16);
                if (hi < 0 || lo < 0) {
                    throw new IllegalArgumentException("malformed percent-encoding in AsyncAPI $ref: " + context);
                }
                out.write((hi << 4) | lo);
                i += 3;
            } else {
                out.writeBytes(new String(Character.toChars(cp)).getBytes(StandardCharsets.UTF_8));
                i += Character.charCount(cp);
            }
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    record RefTarget(JsonNode node, Path document) {
    }

    private record AcquisitionEvidence(String rootSha256, String closureSha256) {
    }
}
