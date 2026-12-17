package org.pipelineframework.representation.asyncapi;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.pipelineframework.connector.ConnectorProviderManifestLoader;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationBindingCatalog;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationCatalog;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationPin;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationRepresentationBinding;
import org.pipelineframework.connector.asyncapi.AsyncApiPinnedJson;
import org.pipelineframework.connector.asyncapi.AsyncApiRepresentationMappingOptions;
import org.pipelineframework.connector.asyncapi.AsyncApiRepresentationMode;
import org.pipelineframework.connector.asyncapi.AsyncApiWireSchema;
import org.pipelineframework.representation.spi.ArtifactDescription;
import org.pipelineframework.representation.spi.ArtifactKind;
import org.pipelineframework.representation.spi.ArtifactPhase;
import org.pipelineframework.representation.spi.OperationBoundaryClaim;
import org.pipelineframework.representation.spi.OperationBoundaryRequest;
import org.pipelineframework.representation.spi.OperationProviderGenerationRequest;
import org.pipelineframework.representation.spi.OperationRepresentationRequest;
import org.pipelineframework.representation.spi.OperationRepresentationRole;
import org.pipelineframework.representation.spi.ProviderMetadata;
import org.pipelineframework.representation.spi.ProviderSchemaFragment;
import org.pipelineframework.representation.spi.RepresentationMappingRequest;
import org.pipelineframework.representation.spi.RepresentationProvider;
import org.pipelineframework.representation.spi.ResolvedOperationRepresentation;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/** Resolves deterministic mappings for operations pinned by the generic AsyncAPI Connector. */
public final class AsyncApiRepresentationProvider implements RepresentationProvider {
    public static final String KEY = "asyncapi";
    private static final String CONNECTOR = "asyncapi.client";
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    private final Map<String, AsyncApiOperationPin> pins;

    public AsyncApiRepresentationProvider() {
        this(AsyncApiOperationCatalog.load(ConnectorProviderManifestLoader.metadataClassLoader(
            AsyncApiRepresentationProvider.class)));
    }

    AsyncApiRepresentationProvider(AsyncApiOperationCatalog catalogue) {
        Map<String, AsyncApiOperationPin> indexed = new LinkedHashMap<>();
        catalogue.operations().forEach(pin -> indexed.put(pin.identity(), pin));
        pins = Map.copyOf(indexed);
    }

    @Override
    public ProviderMetadata metadata() {
        return new ProviderMetadata(KEY, Set.of(), Set.of(
            "connector-operation", "direct", "generated-options", "explicit-mapper"));
    }

    @Override
    public boolean supportsOperationProvider(String connectorProviderId, int connectorProviderMajorVersion) {
        return CONNECTOR.equals(connectorProviderId) && connectorProviderMajorVersion == 1;
    }

    @Override
    public Optional<OperationBoundaryClaim> claimOperation(OperationBoundaryRequest boundary) {
        if (!CONNECTOR.equals(boundary.connectorProviderId())) return Optional.empty();
        if (boundary.connectorProviderMajorVersion() != 1) {
            throw new IllegalStateException("AsyncAPI representation provider requires asyncapi.client major version 1");
        }
        String identity = boundary.operationKind() + ":" + boundary.operationId() + ":" + boundary.operationMajorVersion();
        AsyncApiOperationPin pin = Optional.ofNullable(pins.get(identity)).orElseThrow(() ->
            new IllegalStateException("selected asyncapi.client operation has no immutable AsyncAPI pin: " + identity));
        requireCanonical(pin.inputType(), boundary.inputType().name(), boundary.inputType().targetTypeName(), "input");
        requireCanonical(pin.outputType(), boundary.outputType().name(), boundary.outputType().targetTypeName(), "output");
        var request = new OperationBoundaryClaim.WireBoundary(
            pin.payloadMappingKey(),
            pin.payloadSchema().canonicalJson(),
            pin.payloadSchema().sha256(),
            pin.runtimeSuppliedPaths());
        var responses = List.of(new OperationBoundaryClaim.WireBoundary(
            pin.acknowledgement().mappingKey(),
            pin.acknowledgement().schema().canonicalJson(),
            pin.acknowledgement().schema().sha256()));
        var callbacks = pin.reply().map(reply -> List.of(new OperationBoundaryClaim.CallbackBoundary(
            reply.id(),
            reply.inputType(),
            new OperationBoundaryClaim.WireBoundary(
                reply.payloadMappingKey(),
                reply.payloadSchema().canonicalJson(),
                reply.payloadSchema().sha256())))).orElse(List.of());
        return Optional.of(new OperationBoundaryClaim(KEY, request, responses, callbacks));
    }

    @Override
    public Optional<ResolvedOperationRepresentation> resolveOperation(OperationRepresentationRequest request) {
        if (!KEY.equals(request.claim().providerKey())) return Optional.empty();
        String authorableWireSchema = new AsyncApiWireSchema(request.wireBoundary().schemaJson())
            .withoutRuntimeSuppliedPaths(request.runtimeSuppliedPaths()).canonicalJson();
        Optional<RepresentationMappingRequest> authored = request.authoredMapping();
        if (authored.isEmpty() || direct(authored.orElseThrow())) {
            if (!AsyncApiSchemaCompatibility.equivalent(request.canonicalSchemaJson(), authorableWireSchema)) {
                throw new IllegalStateException("AsyncAPI operation mapping '" + request.wireBoundary().mappingKey()
                    + "' is not direct; add deterministic options or an explicit representation type and Mapper");
            }
            return Optional.of(resolved(request, AsyncApiRepresentationMode.DIRECT, Optional.empty(), Optional.empty(),
                Map.of()));
        }
        RepresentationMappingRequest mapping = authored.orElseThrow();
        if (mapping.representationType().isPresent() != mapping.mapperType().isPresent()) {
            throw new IllegalStateException("AsyncAPI operation mapping '" + mapping.key()
                + "' requires both representation type and mapper");
        }
        if (mapping.mapperType().isPresent()) {
            if (!mapping.options().isEmpty()) {
                throw new IllegalStateException("curated AsyncAPI operation mapping '" + mapping.key()
                    + "' cannot also declare generated mapping options");
            }
            return Optional.of(resolved(request, AsyncApiRepresentationMode.CURATED,
                mapping.representationType(), mapping.mapperType(), Map.of()));
        }
        AsyncApiRepresentationMappingOptions options = AsyncApiRepresentationMappingOptions.from(mapping.options());
        AsyncApiSchemaCompatibility.validate(request.canonicalSchemaJson(), authorableWireSchema, options);
        String fingerprint = fingerprint(request, AsyncApiRepresentationMode.GENERATED, mapping.options());
        String mapperType = "org.pipelineframework.generated.asyncapi.AsyncApiMapping_"
            + sanitize(mapping.key()) + "_" + fingerprint.substring(0, 12);
        return Optional.of(new ResolvedOperationRepresentation(KEY, request.boundary().boundaryIdentity(), request.role(),
            mapping.key(), request.canonicalType(), AsyncApiRepresentationMode.GENERATED.name(),
            Optional.of("tools.jackson.databind.JsonNode"), Optional.of(mapperType), fingerprint,
            mapping.options(), canonicalFingerprint(request)));
    }

    @Override
    public List<ArtifactDescription> describeOperationArtifacts(OperationProviderGenerationRequest request) {
        List<ResolvedOperationRepresentation> values = request.representations().stream()
            .filter(value -> KEY.equals(value.providerKey()))
            .sorted(Comparator.comparing(ResolvedOperationRepresentation::mappingKey)).toList();
        List<ArtifactDescription> artifacts = new ArrayList<>();
        values.stream().filter(value -> AsyncApiRepresentationMode.GENERATED.name().equals(value.mode()))
            .forEach(value -> artifacts.add(mapperArtifact(value)));
        List<AsyncApiOperationRepresentationBinding> bindings = values.stream().map(value ->
            new AsyncApiOperationRepresentationBinding(value.mappingKey(), AsyncApiRepresentationMode.valueOf(value.mode()),
                value.representationType(), value.mapperType(), value.mappingFingerprint())).toList();
        artifacts.add(new ArtifactDescription(KEY, ArtifactPhase.RESOURCE, ArtifactKind.RESOURCE,
            AsyncApiOperationBindingCatalog.RESOURCE_PATH, new AsyncApiOperationBindingCatalog(bindings).json(), 0));
        return List.copyOf(artifacts);
    }

    @Override
    public ProviderSchemaFragment schema() {
        return new ProviderSchemaFragment(KEY, Optional.empty(), Optional.of("""
            {"type":"object","additionalProperties":false,"properties":{
              "type":{"type":"string"},"mapper":{"type":"string"},
                "options":{"type":"object","additionalProperties":false,
                "properties":{"fields":{"type":"object"},"constants":{"type":"object"},
                  "enums":{"type":"object"},"jsonObjects":{"type":"object"},"collections":{"type":"array"},
                  "discriminator":{"type":"object"}}}}}
            """.strip()), Optional.of(
                "AsyncAPI operation mappings are direct, bounded deterministic options, or an exact curated Mapper."));
    }

    private static ResolvedOperationRepresentation resolved(
        OperationRepresentationRequest request,
        AsyncApiRepresentationMode mode,
        Optional<String> representationType,
        Optional<String> mapperType,
        Map<String, Object> options
    ) {
        return new ResolvedOperationRepresentation(KEY, request.boundary().boundaryIdentity(), request.role(),
            request.wireBoundary().mappingKey(), request.canonicalType(), mode.name(), representationType, mapperType,
            fingerprint(request, mode, options), options, canonicalFingerprint(request));
    }

    private static Optional<String> canonicalFingerprint(OperationRepresentationRequest request) {
        if (request.runtimeSuppliedPaths().isEmpty() && request.role() != OperationRepresentationRole.CALLBACK) {
            return Optional.empty();
        }
        return Optional.of(AsyncApiPinnedJson.sha256(AsyncApiPinnedJson.canonicalize(
            AsyncApiPinnedJson.parse(request.canonicalSchemaJson()))));
    }

    private static String fingerprint(
        OperationRepresentationRequest request,
        AsyncApiRepresentationMode mode,
        Map<String, Object> options
    ) {
        var node = JSON.createObjectNode();
        node.put("mappingKey", request.wireBoundary().mappingKey());
        node.put("role", request.role().name());
        node.put("canonicalType", request.canonicalType().name());
        node.set("canonicalSchema", AsyncApiPinnedJson.parse(request.canonicalSchemaJson()));
        node.put("wireSchemaFingerprint", request.wireBoundary().schemaFingerprint());
        node.put("mode", mode.name());
        node.set("options", JSON.valueToTree(options));
        if (!request.runtimeSuppliedPaths().isEmpty()) {
            node.set("runtimeSuppliedPaths", JSON.valueToTree(request.runtimeSuppliedPaths()));
        }
        request.authoredMapping().flatMap(RepresentationMappingRequest::representationType)
            .ifPresent(value -> node.put("representationType", value));
        request.authoredMapping().flatMap(RepresentationMappingRequest::mapperType)
            .ifPresent(value -> node.put("mapperType", value));
        return AsyncApiPinnedJson.sha256(AsyncApiPinnedJson.canonicalize(node));
    }

    private static boolean direct(RepresentationMappingRequest mapping) {
        return mapping.representationType().isEmpty() && mapping.mapperType().isEmpty() && mapping.options().isEmpty();
    }

    private static void requireCanonical(String expected, String identity, String javaType, String role) {
        if (!expected.equals(identity) && !expected.equals(javaType)) {
            throw new IllegalStateException("pinned AsyncAPI " + role + " canonical identity '" + expected
                + "' disagrees with selected operation boundary '" + identity + "' (" + javaType + ")");
        }
    }

    private static String sanitize(String value) {
        String result = value.replaceAll("[^A-Za-z0-9]+", "_");
        return Character.isJavaIdentifierStart(result.charAt(0)) ? result : "M_" + result;
    }

    private static ArtifactDescription mapperArtifact(ResolvedOperationRepresentation value) {
        String mapper = value.mapperType().orElseThrow();
        int separator = mapper.lastIndexOf('.');
        String packageName = mapper.substring(0, separator);
        String simpleName = mapper.substring(separator + 1);
        String options = AsyncApiPinnedJson.canonicalize(JSON.valueToTree(value.generationConfiguration()));
        String escaped = options.replace("\\", "\\\\").replace("\"", "\\\"");
        String source = """
            package %s;

            public final class %s implements org.pipelineframework.mapper.Mapper<%s, tools.jackson.databind.JsonNode> {
                private static final tools.jackson.databind.ObjectMapper JSON = tools.jackson.databind.json.JsonMapper.builder().build();
                private static final org.pipelineframework.connector.asyncapi.AsyncApiRepresentationMappingOptions OPTIONS = options();

                @Override
                public %s fromExternal(tools.jackson.databind.JsonNode external) {
                    return JSON.convertValue(org.pipelineframework.connector.asyncapi.AsyncApiOptionMappingSupport.fromWire(external, OPTIONS), %s.class);
                }

                @Override
                public tools.jackson.databind.JsonNode toExternal(%s domain) {
                    return org.pipelineframework.connector.asyncapi.AsyncApiOptionMappingSupport.toWire(JSON.valueToTree(domain), OPTIONS);
                }

                @SuppressWarnings("unchecked")
                private static org.pipelineframework.connector.asyncapi.AsyncApiRepresentationMappingOptions options() {
                    try {
                        java.util.Map<String, Object> value = JSON.readValue("%s", java.util.Map.class);
                        return org.pipelineframework.connector.asyncapi.AsyncApiRepresentationMappingOptions.from(value);
                    } catch (tools.jackson.core.JacksonException failure) {
                        throw new IllegalStateException("invalid generated AsyncAPI representation options", failure);
                    }
                }
            }
            """.formatted(packageName, simpleName, value.canonicalType().targetTypeName(),
                value.canonicalType().targetTypeName(), value.canonicalType().targetTypeName(),
                value.canonicalType().targetTypeName(), escaped);
        return new ArtifactDescription(KEY, ArtifactPhase.SOURCE, ArtifactKind.JAVA_SOURCE,
            mapper.replace('.', '/') + ".java", source, 0);
    }
}
