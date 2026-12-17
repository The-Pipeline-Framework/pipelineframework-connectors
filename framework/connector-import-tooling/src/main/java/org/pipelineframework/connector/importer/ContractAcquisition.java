package org.pipelineframework.connector.importer;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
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

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/** Bounded HTTPS contract acquisition and local reference rewriting shared by release-time importers. */
public final class ContractAcquisition {
    public static final int MAX_DOCUMENTS = 64;
    public static final int MAX_DOCUMENT_BYTES = 4 * 1024 * 1024;
    public static final long MAX_CLOSURE_BYTES = 16L * 1024 * 1024;
    public static final int MAX_REFERENCE_DEPTH = 32;
    private static final ObjectMapper YAML = YAMLMapper.builder().build();
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    private ContractAcquisition() {
    }

    public static Acquisition acquire(
        URI source,
        Path snapshot,
        Set<String> configuredAllowedOrigins,
        Fetcher fetcher,
        String label
    ) throws IOException, InterruptedException {
        String subject = Objects.requireNonNull(label, "acquisition label must not be null");
        URI root = validateDocumentUri(source, subject + " acquisition source");
        if (root.getFragment() != null) {
            throw new IllegalArgumentException(subject + " acquisition source must not contain a fragment");
        }
        Path target = Objects.requireNonNull(snapshot, subject + " snapshot must not be null")
            .toAbsolutePath().normalize();
        Set<String> allowedOrigins = new LinkedHashSet<>();
        allowedOrigins.add(origin(root));
        Objects.requireNonNull(configuredAllowedOrigins, "allowed origins must not be null").stream()
            .map(value -> validateOrigin(URI.create(value), subject))
            .forEach(allowedOrigins::add);
        Map<URI, Document> documents = new LinkedHashMap<>();
        collect(root, 0, allowedOrigins, Objects.requireNonNull(fetcher, subject + " fetcher must not be null"),
            documents, new LinkedHashSet<>(), subject);
        Map<URI, Path> destinations = destinations(root, target, documents.keySet());
        for (Map.Entry<URI, Document> entry : documents.entrySet()) {
            JsonNode rewritten = entry.getValue().node().deepCopy();
            rewriteReferences(rewritten, entry.getKey(), destinations.get(entry.getKey()), destinations, subject);
            atomicWrite(destinations.get(entry.getKey()), YAML.writeValueAsBytes(rewritten));
        }
        String closureDigest = digest(documents);
        List<AcquiredDocument> acquired = documents.entrySet().stream()
            .sorted(Map.Entry.comparingByKey(Comparator.comparing(URI::toASCIIString)))
            .map(entry -> new AcquiredDocument(entry.getKey().toASCIIString(), sha256(entry.getValue().bytes()),
                target.getParent().relativize(destinations.get(entry.getKey())).toString().replace('\\', '/')))
            .toList();
        Acquisition result = new Acquisition(root.toASCIIString(), sha256(documents.get(root).bytes()),
            closureDigest, acquired);
        atomicWrite(manifest(target), JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(result));
        return result;
    }

    public static Path manifest(Path snapshot) {
        return snapshot.resolveSibling(snapshot.getFileName() + ".acquisition.json");
    }

    private static void collect(
        URI uri,
        int depth,
        Set<String> allowedOrigins,
        Fetcher fetcher,
        Map<URI, Document> documents,
        Set<URI> active,
        String subject
    ) throws IOException, InterruptedException {
        if (depth > MAX_REFERENCE_DEPTH) {
            throw new IllegalArgumentException(subject + " acquisition reference depth exceeds limit");
        }
        URI documentUri = withoutFragment(validateDocumentUri(uri, subject + " reference"));
        if (!allowedOrigins.contains(origin(documentUri))) {
            throw new IllegalArgumentException(subject + " reference origin is not explicitly allowed: " + origin(documentUri));
        }
        if (active.contains(documentUri)) {
            throw new IllegalArgumentException(subject + " acquisition reference closure contains a cycle at " + documentUri);
        }
        if (documents.containsKey(documentUri)) return;
        if (documents.size() >= MAX_DOCUMENTS) {
            throw new IllegalArgumentException(subject + " acquisition reference closure exceeds document limit");
        }
        byte[] bytes = Objects.requireNonNull(fetcher.fetch(documentUri), subject + " fetcher returned null bytes");
        if (bytes.length > MAX_DOCUMENT_BYTES) {
            throw new IllegalArgumentException(subject + " document exceeds byte limit");
        }
        long closureBytes = documents.values().stream().mapToLong(value -> value.bytes().length).sum() + bytes.length;
        if (closureBytes > MAX_CLOSURE_BYTES) {
            throw new IllegalArgumentException(subject + " acquisition closure exceeds byte limit");
        }
        JsonNode node = YAML.readTree(bytes);
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException(subject + " acquired document must be an object");
        }
        documents.put(documentUri, new Document(bytes.clone(), node));
        active.add(documentUri);
        List<String> references = new ArrayList<>();
        collectReferences(node, references);
        for (String reference : references.stream().sorted().toList()) {
            String resource = reference.split("#", 2)[0];
            if (resource.isBlank()) continue;
            collect(documentUri.resolve(resource), depth + 1, allowedOrigins, fetcher, documents, active, subject);
        }
        active.remove(documentUri);
    }

    private static Map<URI, Path> destinations(URI root, Path target, Set<URI> sources) {
        Map<URI, Path> result = new LinkedHashMap<>();
        result.put(root, target);
        Path referenceDirectory = target.resolveSibling(target.getFileName() + ".refs");
        sources.stream().filter(source -> !source.equals(root)).sorted(Comparator.comparing(URI::toASCIIString))
            .forEach(source -> result.put(source, referenceDirectory.resolve(sha256(
                source.toASCIIString().getBytes(StandardCharsets.UTF_8)) + extension(source))));
        return result;
    }

    private static void rewriteReferences(
        JsonNode node,
        URI source,
        Path localSource,
        Map<URI, Path> destinations,
        String subject
    ) {
        if (node.isObject()) {
            ObjectNode object = (ObjectNode) node;
            List<Map.Entry<String, JsonNode>> entries = new ArrayList<>();
            object.properties().forEach(entries::add);
            for (Map.Entry<String, JsonNode> entry : entries) {
                if ("$ref".equals(entry.getKey()) && entry.getValue().isString()) {
                    String reference = entry.getValue().textValue();
                    String[] split = reference.split("#", 2);
                    if (!split[0].isBlank()) {
                        URI targetUri = withoutFragment(source.resolve(split[0]));
                        Path localTarget = destinations.get(targetUri);
                        if (localTarget == null) {
                            throw new IllegalArgumentException(subject + " reference was not acquired: " + targetUri);
                        }
                        String relative = localSource.getParent().relativize(localTarget).toString().replace('\\', '/');
                        object.put(entry.getKey(), relative + (split.length == 2 ? "#" + split[1] : ""));
                    }
                } else {
                    rewriteReferences(entry.getValue(), source, localSource, destinations, subject);
                }
            }
        } else if (node.isArray()) {
            node.forEach(value -> rewriteReferences(value, source, localSource, destinations, subject));
        }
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
            node.forEach(value -> collectReferences(value, references));
        }
    }

    private static URI validateDocumentUri(URI uri, String label) {
        URI value = Objects.requireNonNull(uri, label + " must not be null");
        if (!value.isAbsolute() || !"https".equalsIgnoreCase(value.getScheme()) || value.getHost() == null
            || value.getUserInfo() != null) {
            throw new IllegalArgumentException(label + " must be an absolute HTTPS URI without user info");
        }
        return value.normalize();
    }

    private static String validateOrigin(URI uri, String subject) {
        URI value = validateDocumentUri(uri, subject + " allowed origin");
        if ((!value.getPath().isEmpty() && !"/".equals(value.getPath())) || value.getQuery() != null
            || value.getFragment() != null) {
            throw new IllegalArgumentException(subject + " allowed origins must contain only scheme, host, and optional port");
        }
        return origin(value);
    }

    private static String origin(URI uri) {
        int port = uri.getPort() < 0 ? 443 : uri.getPort();
        return "https://" + uri.getHost().toLowerCase(Locale.ROOT) + ":" + port;
    }

    private static URI withoutFragment(URI uri) {
        if (uri.getFragment() == null) return uri;
        return URI.create(uri.toASCIIString().substring(0, uri.toASCIIString().indexOf('#')));
    }

    private static String extension(URI uri) {
        String path = uri.getPath().toLowerCase(Locale.ROOT);
        if (path.endsWith(".json")) return ".json";
        if (path.endsWith(".yml")) return ".yml";
        return ".yaml";
    }

    private static void atomicWrite(Path target, byte[] bytes) throws IOException {
        Files.createDirectories(target.getParent());
        Path temporary = Files.createTempFile(target.getParent(), target.getFileName().toString(), ".tmp");
        try {
            Files.write(temporary, bytes);
            try {
                Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException ignored) {
                Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static String digest(Map<URI, Document> documents) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            documents.entrySet().stream().sorted(Map.Entry.comparingByKey(Comparator.comparing(URI::toASCIIString)))
                .forEach(entry -> {
                    digest.update(entry.getKey().toASCIIString().getBytes(StandardCharsets.UTF_8));
                    digest.update((byte) 0);
                    digest.update(entry.getValue().bytes());
                    digest.update((byte) 0);
                });
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    public static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    @FunctionalInterface
    public interface Fetcher {
        byte[] fetch(URI uri) throws IOException, InterruptedException;
    }

    public record Acquisition(String source, String rootSha256, String originalClosureSha256, List<AcquiredDocument> documents) {
        public Acquisition {
            source = Objects.requireNonNull(source, "acquisition source must not be null");
            rootSha256 = Objects.requireNonNull(rootSha256, "acquisition root digest must not be null");
            originalClosureSha256 = Objects.requireNonNull(originalClosureSha256, "acquisition closure digest must not be null");
            documents = List.copyOf(Objects.requireNonNull(documents, "acquired documents must not be null"));
        }
    }

    public record AcquiredDocument(String source, String sha256, String localPath) {
    }

    private record Document(byte[] bytes, JsonNode node) {
        private Document {
            bytes = bytes.clone();
            node = Objects.requireNonNull(node, "document node must not be null");
        }

        @Override
        public byte[] bytes() {
            return bytes.clone();
        }
    }
}
