package org.pipelineframework.connector.asyncapi.maven;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.ConnectorConfigFieldDescriptor;
import org.pipelineframework.connector.ConnectorConfigSchemaDescriptor;
import org.pipelineframework.connector.ConnectorConfigValueType;
import org.pipelineframework.connector.ConnectorInboundEventDescriptor;
import org.pipelineframework.connector.ConnectorOperationDescriptor;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorOperationTypeContract;
import org.pipelineframework.connector.ConnectorProviderArtifactDescriptor;
import org.pipelineframework.connector.ConnectorProviderDescriptor;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderVersion;
import org.pipelineframework.connector.asyncapi.AsyncApiAckPin;
import org.pipelineframework.connector.asyncapi.AsyncApiChannelBindingPin;
import org.pipelineframework.connector.asyncapi.AsyncApiCloudEventsPin;
import org.pipelineframework.connector.asyncapi.AsyncApiIdempotencyKeyPin;
import org.pipelineframework.connector.asyncapi.AsyncApiInboundEventCatalog;
import org.pipelineframework.connector.asyncapi.AsyncApiInboundEventPin;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationCatalog;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationPin;
import org.pipelineframework.connector.asyncapi.AsyncApiPinnedJson;
import org.pipelineframework.connector.asyncapi.AsyncApiReplyPin;
import org.pipelineframework.connector.asyncapi.AsyncApiSecurityConstraint;
import org.pipelineframework.connector.asyncapi.AsyncApiSecurityRequirement;
import org.pipelineframework.connector.asyncapi.AsyncApiWireSchema;
import org.pipelineframework.connector.importer.ConnectorImportResource;
import org.pipelineframework.connector.importer.ConnectorImportWriter;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** Converts explicit AsyncAPI 3.0.0 import selections into release-pinned AsyncAPI Connector capabilities. */
final class AsyncApiImportEngine {
    static final String PIN_PATH = AsyncApiOperationCatalog.RESOURCE_PATH;
    static final String INBOUND_PIN_PATH = AsyncApiInboundEventCatalog.RESOURCE_PATH;
    static final String PROVENANCE_PATH = ConnectorImportWriter.PROVENANCE_RESOURCE_PATH;
    private static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("asyncapi.client");
    private static final Set<String> SCHEMA_MAP_KEYWORDS = Set.of(
        "properties", "patternProperties", "$defs", "definitions", "dependentSchemas");
    private static final Set<String> LITERAL_VALUE_KEYWORDS = Set.of("const", "enum", "default", "examples");
    private static final ObjectMapper JSON = JsonMapper.builder()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .build();

    ImportedArtifacts importContract(AbstractAsyncApiImportMojo.LoadedImport loaded) {
        AsyncApiImportConfiguration configuration = loaded.configuration();
        require(configuration.schemaVersion == 1, "AsyncAPI import schemaVersion must be 1");
        String importId = text(configuration.importId, "AsyncAPI import ID");
        List<AsyncApiImportConfiguration.OperationSelection> opSelections =
            Optional.ofNullable(configuration.operations).orElse(List.of());
        List<AsyncApiImportConfiguration.InboundEventSelection> eventSelections =
            Optional.ofNullable(configuration.inboundEvents).orElse(List.of());
        require(!opSelections.isEmpty() || !eventSelections.isEmpty(),
            "AsyncAPI import must select at least one operation or inboundEvent");
        if (configuration.source != null && configuration.source.closureSha256 != null
            && !configuration.source.closureSha256.isBlank()) {
            require(loaded.closure().digest().equalsIgnoreCase(configuration.source.closureSha256.trim()),
                "AsyncAPI closure digest does not match source.closureSha256");
        }
        List<AsyncApiOperationPin> pins = opSelections.stream()
            .map(selection -> operation(loaded.closure(), selection))
            .sorted(Comparator.comparing(AsyncApiOperationPin::identity))
            .toList();
        List<AsyncApiInboundEventPin> inboundPins = eventSelections.stream()
            .map(selection -> inboundEvent(loaded.closure(), selection))
            .sorted(Comparator.comparing(AsyncApiInboundEventPin::identity))
            .toList();
        List<ConnectorOperationDescriptor> descriptors = pins.stream().map(AsyncApiImportEngine::descriptor).toList();
        List<ConnectorInboundEventDescriptor> inboundDescriptors = inboundPins.stream()
            .map(AsyncApiInboundEventPin::descriptor).toList();
        var providerSchema = new ConnectorConfigSchemaDescriptor("asyncapi.client.provider", 1, List.of(
            new ConnectorConfigFieldDescriptor("connection", ConnectorConfigValueType.CONNECTION_REF, true),
            new ConnectorConfigFieldDescriptor("maxMessageBytes", ConnectorConfigValueType.INTEGER, false),
            new ConnectorConfigFieldDescriptor("sendTimeout", ConnectorConfigValueType.DURATION, false)));
        var provider = new ConnectorProviderArtifactDescriptor(
            new ConnectorProviderDescriptor(PROVIDER_ID, new ConnectorProviderVersion(1, 0), Optional.of(providerSchema)),
            descriptors, List.of(), inboundDescriptors);
        String provenance = provenance(importId, loaded.closure(), pins, opSelections, inboundPins, eventSelections);
        List<ConnectorImportResource> resources = new ArrayList<>();
        resources.add(new ConnectorImportResource(PIN_PATH, new AsyncApiOperationCatalog(pins).json()));
        if (!inboundPins.isEmpty()) {
            resources.add(new ConnectorImportResource(INBOUND_PIN_PATH, new AsyncApiInboundEventCatalog(inboundPins).json()));
        }
        resources.add(new ConnectorImportResource(PROVENANCE_PATH, provenance));
        return new ImportedArtifacts(provider, List.copyOf(resources), discovery(loaded.closure()));
    }

    String discover(AsyncApiContractClosure.Resolved closure) {
        return discovery(closure);
    }

    private static AsyncApiOperationPin operation(
        AsyncApiContractClosure.Resolved closure,
        AsyncApiImportConfiguration.OperationSelection selection
    ) {
        require(selection != null && selection.source != null, "AsyncAPI operation selection requires source");
        String sourceOpKey = text(selection.source.operation, "AsyncAPI source operation");
        String sourceAction = text(selection.source.action, "AsyncAPI source action").toLowerCase(Locale.ROOT);
        require("send".equals(sourceAction),
            "AsyncAPI operations[] supports only action: send; independent action: receive is an inbound event trigger");
        String sourceChannelKey = text(selection.source.channel, "AsyncAPI source channel");
        String sourceMessageKey = text(selection.source.message, "AsyncAPI source message");

        JsonNode operationsNode = closure.rootNode().path("operations");
        require(operationsNode.isObject() && operationsNode.has(sourceOpKey),
            "selected AsyncAPI operation was not discovered: " + sourceOpKey);
        var opRef = closure.dereference(operationsNode.get(sourceOpKey), closure.root());
        ObjectNode opNode = applyTraits(closure, requireObject(opRef.node(), "AsyncAPI operation " + sourceOpKey),
            opRef.document());
        String actualAction = opNode.path("action").asString("").trim().toLowerCase(Locale.ROOT);
        require("send".equals(actualAction),
            "selected AsyncAPI operation '" + sourceOpKey + "' has action '" + actualAction + "', expected 'send'");

        ChannelRef channelRef = resolveChannel(closure, opNode.path("channel"), opRef.document(),
            "operation " + sourceOpKey);
        require(sourceChannelKey.equals(channelRef.channelKey()),
            "selected AsyncAPI channel '" + sourceChannelKey + "' disagrees with operation channel '"
                + channelRef.channelKey() + "'");

        MessageRef messageRef = selectMessage(closure, opNode, opRef.document(), channelRef, sourceMessageKey);
        ObjectNode messageNode = messageRef.node();
        require("APPLICATION_BOUND".equals(selection.server),
            "AsyncAPI operations must select server: APPLICATION_BOUND");
        String kind = text(selection.kind, "TPF operation kind").toUpperCase(Locale.ROOT);
        require("COMMAND".equals(kind), "AsyncAPI send operation kind must be explicitly COMMAND");
        String operationId = text(selection.operation, "TPF operation identity");
        require(selection.version > 0, "TPF operation version must be positive");
        String inputType = text(selection.input, "TPF operation input type");
        String outputType = text(selection.output, "TPF operation output type");

        AsyncApiChannelBindingPin binding = channelBinding(selection.channelBinding);
        AsyncApiSecurityConstraint security = security(closure, opNode, opRef.document(), selection.security);

        require(selection.message != null, "AsyncAPI operation requires explicit message selection");
        String defaultContentType = messageNode.path("contentType").asString(
            closure.rootNode().path("defaultContentType").asString("application/json"));
        String contentType = selection.message.contentType == null || selection.message.contentType.isBlank()
            ? defaultContentType : selection.message.contentType;
        String payloadMappingKey = selection.message.payloadRepresentation == null
            || selection.message.payloadRepresentation.isBlank()
            ? "asyncapi." + operationId + ".payload" : selection.message.payloadRepresentation;
        AsyncApiWireSchema payloadSchema = extractJsonSchema(closure, messageNode.path("payload"),
            messageRef.document(), "message '" + sourceMessageKey + "' payload");
        Optional<AsyncApiWireSchema> headersSchema = messageNode.has("headers") && !messageNode.path("headers").isNull()
            ? Optional.of(extractJsonSchema(closure, messageNode.path("headers"),
                messageRef.document(), "message '" + sourceMessageKey + "' headers"))
            : Optional.empty();
        Map<String, String> headerSources = Optional.ofNullable(selection.message.headerSources).orElse(Map.of());
        validateHeaderSourcesAgainstSchema(headerSources, headersSchema);

        AsyncApiCloudEventsPin cloudEvents = cloudEvents(selection.message.cloudEvents);
        Optional<AsyncApiIdempotencyKeyPin> idempotency = idempotency(selection.providerIdempotencyKey);
        AsyncApiAckPin ack = acknowledgement(selection.acknowledgement, operationId);
        Optional<AsyncApiReplyPin> reply = reply(closure, opNode, opRef.document(), selection, operationId);

        return new AsyncApiOperationPin(operationId, selection.version, inputType, outputType, sourceChannelKey,
            sourceMessageKey, contentType, binding, cloudEvents, payloadSchema, payloadMappingKey, headersSchema,
            headerSources, security, idempotency, ack, reply, closure.digest());
    }

    private static AsyncApiInboundEventPin inboundEvent(
        AsyncApiContractClosure.Resolved closure,
        AsyncApiImportConfiguration.InboundEventSelection selection
    ) {
        require(selection != null && selection.source != null, "AsyncAPI inboundEvent selection requires source");
        String sourceOpKey = text(selection.source.operation, "AsyncAPI inbound source operation");
        String sourceAction = text(selection.source.action, "AsyncAPI inbound source action").toLowerCase(Locale.ROOT);
        require("receive".equals(sourceAction),
            "AsyncAPI inboundEvents[] requires action: receive");
        String sourceChannelKey = text(selection.source.channel, "AsyncAPI inbound source channel");
        String sourceMessageKey = text(selection.source.message, "AsyncAPI inbound source message");

        JsonNode operationsNode = closure.rootNode().path("operations");
        require(operationsNode.isObject() && operationsNode.has(sourceOpKey),
            "selected AsyncAPI receive operation was not discovered: " + sourceOpKey);
        var opRef = closure.dereference(operationsNode.get(sourceOpKey), closure.root());
        ObjectNode opNode = applyTraits(closure, requireObject(opRef.node(), "AsyncAPI operation " + sourceOpKey),
            opRef.document());
        String actualAction = opNode.path("action").asString("").trim().toLowerCase(Locale.ROOT);
        require("receive".equals(actualAction),
            "selected AsyncAPI operation '" + sourceOpKey + "' has action '" + actualAction + "', expected 'receive'");

        ChannelRef channelRef = resolveChannel(closure, opNode.path("channel"), opRef.document(),
            "inbound operation " + sourceOpKey);
        require(sourceChannelKey.equals(channelRef.channelKey()),
            "selected AsyncAPI inbound channel '" + sourceChannelKey + "' disagrees with operation channel '"
                + channelRef.channelKey() + "'");

        MessageRef messageRef = selectMessage(closure, opNode, opRef.document(), channelRef, sourceMessageKey);
        ObjectNode messageNode = messageRef.node();
        require("APPLICATION_BOUND".equals(selection.server),
            "AsyncAPI inboundEvents must select server: APPLICATION_BOUND");
        String eventId = text(selection.event, "TPF inbound event identity");
        require(selection.version > 0, "TPF inbound event version must be positive");
        String inputType = text(selection.input, "TPF inbound event input type");
        String protocol = selection.protocol == null || selection.protocol.isBlank()
            ? "http" : selection.protocol.trim();

        AsyncApiSecurityConstraint security = security(closure, opNode, opRef.document(), selection.security);
        require(selection.message != null, "AsyncAPI inboundEvent requires explicit message selection");
        String defaultContentType = messageNode.path("contentType").asString(
            closure.rootNode().path("defaultContentType").asString("application/json"));
        String contentType = selection.message.contentType == null || selection.message.contentType.isBlank()
            ? defaultContentType : selection.message.contentType;
        String mappingKey = selection.message.representation == null || selection.message.representation.isBlank()
            ? "asyncapi.event." + eventId + ".payload" : selection.message.representation.trim();
        AsyncApiCloudEventsPin.Mode ceMode = selection.message.cloudEventsMode == null
            || selection.message.cloudEventsMode.isBlank()
            ? AsyncApiCloudEventsPin.Mode.NONE
            : AsyncApiCloudEventsPin.Mode.valueOf(selection.message.cloudEventsMode.trim().toUpperCase(Locale.ROOT));
        AsyncApiWireSchema payloadSchema = extractJsonSchema(closure, messageNode.path("payload"),
            messageRef.document(), "inbound message '" + sourceMessageKey + "' payload");
        Optional<AsyncApiIdempotencyKeyPin> idempotency = idempotency(selection.idempotencyKey);

        int ackStatus = 202;
        if (selection.acknowledgement != null && selection.acknowledgement.status != null
            && !selection.acknowledgement.status.isBlank()) {
            String status = selection.acknowledgement.status.trim();
            require(status.matches("2[0-9]{2}"), "inbound event acknowledgement status must be an exact 2xx status");
            ackStatus = Integer.parseInt(status);
        }

        return new AsyncApiInboundEventPin(eventId, selection.version, inputType, sourceChannelKey, sourceMessageKey,
            protocol, contentType, ceMode, payloadSchema, mappingKey, security, idempotency, ackStatus, closure.digest());
    }

    private static Optional<AsyncApiReplyPin> reply(
        AsyncApiContractClosure.Resolved closure,
        ObjectNode initiatingOp,
        Path initiatingDoc,
        AsyncApiImportConfiguration.OperationSelection selection,
        String operationId
    ) {
        if (selection.reply == null) return Optional.empty();
        var selected = selection.reply;
        require(selected.source != null, "AsyncAPI reply selection requires source guards");
        require(initiatingOp.has("reply") && !initiatingOp.path("reply").isNull(),
            "selected AsyncAPI operation does not declare an AsyncAPI 3.0 reply object");
        var replyRef = closure.dereference(initiatingOp.path("reply"), initiatingDoc);
        ObjectNode replyNode = requireObject(replyRef.node(), "AsyncAPI reply");

        ChannelRef replyChannel = resolveChannel(closure, replyNode.path("channel"), replyRef.document(),
            "operation " + selection.source.operation + " reply");
        String expectedChannel = text(selected.source.channel, "reply source channel");
        require(expectedChannel.equals(replyChannel.channelKey()),
            "selected reply channel '" + expectedChannel + "' disagrees with source reply channel '"
                + replyChannel.channelKey() + "'");

        String expectedMessage = text(selected.source.message, "reply source message");
        MessageRef replyMessageRef = selectMessage(closure, replyNode, replyRef.document(), replyChannel, expectedMessage);
        ObjectNode replyMessage = replyMessageRef.node();

        String expectedCorrelation = text(selected.source.correlationIdLocation, "reply correlationIdLocation");
        String discoveredCorrelation = resolveCorrelationLocation(closure, replyMessage, replyMessageRef.document());
        require(expectedCorrelation.equals(discoveredCorrelation),
            "selected reply correlationIdLocation '" + expectedCorrelation
                + "' disagrees with source message correlationId.location '" + discoveredCorrelation + "'");

        Optional<String> addressLocation = Optional.empty();
        boolean sourceHasAddress = replyNode.has("address") && !replyNode.path("address").isNull();
        boolean selectionHasAddress = selected.source.addressLocation != null && !selected.source.addressLocation.isBlank();
        if (sourceHasAddress) {
            var addrRef = closure.dereference(replyNode.path("address"), replyRef.document());
            String discoveredAddr = requireObject(addrRef.node(), "reply.address").path("location").asString("").trim();
            require(!discoveredAddr.isEmpty(), "source reply.address.location must not be blank");
            require(selectionHasAddress,
                "source AsyncAPI reply declares reply.address.location '" + discoveredAddr
                    + "'; declare reply.source.addressLocation explicitly");
            require(selected.source.addressLocation.trim().equals(discoveredAddr),
                "selected reply addressLocation disagrees with source reply.address.location");
            addressLocation = Optional.of(discoveredAddr);
        } else if (selectionHasAddress) {
            throw new IllegalArgumentException(
                "reply selection declares addressLocation but source reply omits reply.address");
        }

        require(selected.message != null, "AsyncAPI reply requires explicit message selection");
        String contentType = selected.message.contentType == null || selected.message.contentType.isBlank()
            ? replyMessage.path("contentType").asString(
                closure.rootNode().path("defaultContentType").asString("application/json"))
            : selected.message.contentType;
        String mappingKey = selected.message.representation == null || selected.message.representation.isBlank()
            ? "asyncapi." + operationId + ".reply" : selected.message.representation;
        AsyncApiWireSchema replySchema = extractJsonSchema(closure, replyMessage.path("payload"),
            replyMessageRef.document(), "reply message '" + expectedMessage + "' payload");

        AsyncApiReplyPin.CorrelationCarrier carrier = selected.correlationCarrier == null
            || selected.correlationCarrier.isBlank()
            ? AsyncApiReplyPin.CorrelationCarrier.SIGNED_RESUME_TOKEN
            : AsyncApiReplyPin.CorrelationCarrier.valueOf(selected.correlationCarrier.trim().toUpperCase(Locale.ROOT));

        Optional<Integer> ackStatus = Optional.empty();
        if (selected.acknowledgement != null && selected.acknowledgement.status != null
            && !selected.acknowledgement.status.isBlank()) {
            String status = selected.acknowledgement.status.trim();
            require(status.matches("2[0-9]{2}"), "reply acknowledgement status must be an exact 2xx status");
            ackStatus = Optional.of(Integer.parseInt(status));
        }

        AsyncApiSecurityConstraint security = security(closure, replyNode, replyRef.document(), selected.security);

        ObjectNode sourceDigestNode = JSON.createObjectNode();
        sourceDigestNode.put("channel", replyChannel.channelKey());
        sourceDigestNode.put("message", expectedMessage);
        sourceDigestNode.put("correlationIdLocation", expectedCorrelation);
        addressLocation.ifPresent(value -> sourceDigestNode.put("addressLocation", value));
        sourceDigestNode.put("closure", closure.digest());
        sourceDigestNode.set("reply", closure.resolveFully(replyNode, replyRef.document()));

        return Optional.of(new AsyncApiReplyPin(
            text(selected.callback, "reply callback identity"),
            operationId,
            selection.version,
            expectedCorrelation,
            addressLocation,
            carrier,
            contentType,
            replySchema,
            mappingKey,
            text(selected.input, "reply canonical input"),
            security,
            ackStatus,
            true,
            AsyncApiPinnedJson.sha256(AsyncApiPinnedJson.canonicalize(sourceDigestNode))));
    }

    private static String resolveCorrelationLocation(
        AsyncApiContractClosure.Resolved closure,
        ObjectNode messageNode,
        Path doc
    ) {
        if (!messageNode.has("correlationId") || messageNode.path("correlationId").isNull()) {
            throw new IllegalArgumentException("AsyncAPI reply message must declare correlationId.location");
        }
        var corrRef = closure.dereference(messageNode.path("correlationId"), doc);
        String location = requireObject(corrRef.node(), "message.correlationId").path("location").asString("").trim();
        require(!location.isEmpty(), "AsyncAPI reply message correlationId.location must not be blank");
        return location;
    }

    private static AsyncApiChannelBindingPin channelBinding(AsyncApiImportConfiguration.ChannelBindingSelection sel) {
        require(sel != null, "AsyncAPI operation requires explicit channelBinding selection");
        return new AsyncApiChannelBindingPin(
            text(sel.protocol, "channelBinding.protocol"),
            optional(sel.eventSource),
            optional(sel.detailType),
            optional(sel.messageGroupIdPath),
            optional(sel.partitionKeyPath),
            optional(sel.relativePathTemplate));
    }

    private static AsyncApiCloudEventsPin cloudEvents(AsyncApiImportConfiguration.CloudEventsSelection sel) {
        if (sel == null || sel.mode == null || sel.mode.isBlank()) {
            return AsyncApiCloudEventsPin.none();
        }
        var mode = AsyncApiCloudEventsPin.Mode.valueOf(sel.mode.trim().toUpperCase(Locale.ROOT));
        if (mode == AsyncApiCloudEventsPin.Mode.NONE) {
            return AsyncApiCloudEventsPin.none();
        }
        return new AsyncApiCloudEventsPin(mode, optional(sel.specVersion), optional(sel.type),
            optional(sel.source), optional(sel.subjectPath));
    }

    private static Optional<AsyncApiIdempotencyKeyPin> idempotency(
        AsyncApiImportConfiguration.ProviderIdempotencyKeySelection sel
    ) {
        if (sel == null) return Optional.empty();
        var location = AsyncApiIdempotencyKeyPin.Location.valueOf(
            text(sel.location, "providerIdempotencyKey.location").toUpperCase(Locale.ROOT));
        var guarantee = AsyncApiIdempotencyKeyPin.Guarantee.valueOf(
            text(sel.guarantee, "providerIdempotencyKey.guarantee").toUpperCase(Locale.ROOT));
        var transform = sel.transform == null || sel.transform.isBlank()
            ? AsyncApiIdempotencyKeyPin.Transform.RAW
            : AsyncApiIdempotencyKeyPin.Transform.valueOf(sel.transform.trim().toUpperCase(Locale.ROOT));
        return Optional.of(new AsyncApiIdempotencyKeyPin(location, optional(sel.target), guarantee, transform));
    }

    private static AsyncApiAckPin acknowledgement(
        AsyncApiImportConfiguration.AcknowledgementSelection sel,
        String operationId
    ) {
        require(sel != null, "AsyncAPI operation requires explicit acknowledgement selection");
        var confirmation = CommandMachineConfirmation.valueOf(
            text(sel.confirmation, "acknowledgement.confirmation").toUpperCase(Locale.ROOT));
        String representation = sel.representation == null || sel.representation.isBlank()
            ? "asyncapi." + operationId + ".receipt" : sel.representation.trim();
        return new AsyncApiAckPin(confirmation, representation, AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA);
    }

    private static AsyncApiSecurityConstraint security(
        AsyncApiContractClosure.Resolved closure,
        ObjectNode operationNode,
        Path operationDoc,
        AsyncApiImportConfiguration.SecuritySelection selected
    ) {
        require(selected != null, "AsyncAPI operation requires explicit security selection");
        List<String> required = Optional.ofNullable(selected.require).orElse(List.of());
        Map<String, AsyncApiSecurityRequirement> advertised = advertisedSecuritySchemes(closure, operationNode, operationDoc);
        if (selected.none) {
            require(required.isEmpty(), "security none: true cannot also require schemes");
            require(advertised.isEmpty(),
                "AsyncAPI operation advertises security schemes; select one explicitly instead of security.none");
            return AsyncApiSecurityConstraint.none();
        }
        require(!required.isEmpty(), "security selection must choose none: true or require declared security schemes");
        List<AsyncApiSecurityRequirement> resolved = new ArrayList<>();
        for (String schemeName : required) {
            String key = text(schemeName, "security scheme name");
            AsyncApiSecurityRequirement found = advertised.get(key);
            if (found == null) {
                // Also allow matching a scheme defined in components.securitySchemes when operation.security is absent
                found = lookupComponentSecurityScheme(closure, key).orElseThrow(() ->
                    new IllegalArgumentException("selected AsyncAPI security scheme was not discovered: " + key));
                if (!advertised.isEmpty()) {
                    throw new IllegalArgumentException(
                        "selected AsyncAPI security scheme '" + key + "' is not advertised by the operation");
                }
            }
            resolved.add(found);
        }
        return new AsyncApiSecurityConstraint(resolved);
    }

    /** AsyncAPI 3.0 operation.security is an array of Security Scheme Objects (or $refs to components.securitySchemes). */
    private static Map<String, AsyncApiSecurityRequirement> advertisedSecuritySchemes(
        AsyncApiContractClosure.Resolved closure,
        ObjectNode operationNode,
        Path operationDoc
    ) {
        Map<String, AsyncApiSecurityRequirement> result = new LinkedHashMap<>();
        JsonNode securityArray = operationNode.path("security");
        if (!securityArray.isArray()) return result;
        int inlineIndex = 0;
        for (JsonNode entry : securityArray) {
            String schemeName;
            if (entry.isObject() && entry.path("$ref").isString()) {
                schemeName = lastRefSegment(entry.path("$ref").textValue());
            } else {
                schemeName = "inline-" + (++inlineIndex);
            }
            var target = closure.dereference(entry, operationDoc);
            ObjectNode schemeObj = requireObject(target.node(), "AsyncAPI security scheme " + schemeName);
            result.put(schemeName, securityRequirement(schemeName, schemeObj));
        }
        return result;
    }

    private static Optional<AsyncApiSecurityRequirement> lookupComponentSecurityScheme(
        AsyncApiContractClosure.Resolved closure,
        String schemeName
    ) {
        JsonNode schemes = closure.rootNode().path("components").path("securitySchemes");
        if (!schemes.isObject() || !schemes.has(schemeName)) return Optional.empty();
        var target = closure.dereference(schemes.get(schemeName), closure.root());
        ObjectNode schemeObj = requireObject(target.node(), "components.securitySchemes." + schemeName);
        return Optional.of(securityRequirement(schemeName, schemeObj));
    }

    private static AsyncApiSecurityRequirement securityRequirement(String schemeName, ObjectNode schemeObj) {
        String type = text(schemeObj.path("type").asString(""), "AsyncAPI security scheme type");
        List<String> scopes = extractScopes(schemeObj);
        if ("httpApiKey".equals(type)) {
            String in = text(schemeObj.path("in").asString(""), "AsyncAPI httpApiKey security scheme 'in'");
            String name = text(schemeObj.path("name").asString(""), "AsyncAPI httpApiKey security scheme 'name'");
            return new AsyncApiSecurityRequirement(schemeName, type, scopes, Optional.of(in), Optional.of(name));
        }
        return new AsyncApiSecurityRequirement(schemeName, type, scopes);
    }

    private static List<String> extractScopes(ObjectNode schemeObj) {
        List<String> scopes = new ArrayList<>();
        if (schemeObj.path("scopes").isArray()) {
            schemeObj.path("scopes").forEach(item -> {
                if (item.isString() && !item.textValue().isBlank()) scopes.add(item.textValue().trim());
            });
        }
        return List.copyOf(scopes);
    }

    private static ChannelRef resolveChannel(
        AsyncApiContractClosure.Resolved closure,
        JsonNode channelField,
        Path ownerDoc,
        String context
    ) {
        require(channelField != null && channelField.isObject(),
            "AsyncAPI " + context + " must reference a channel");
        String channelKey;
        if (channelField.path("$ref").isString()) {
            channelKey = lastRefSegment(channelField.path("$ref").textValue());
        } else {
            throw new IllegalArgumentException("AsyncAPI 3.0 " + context + " channel must be a $ref to channels.<key>");
        }
        var target = closure.dereference(channelField, ownerDoc);
        ObjectNode channelNode = requireObject(target.node(), "channel " + channelKey);
        return new ChannelRef(channelKey, channelNode, target.document());
    }

    private static MessageRef selectMessage(
        AsyncApiContractClosure.Resolved closure,
        ObjectNode containerNode,
        Path containerDoc,
        ChannelRef channel,
        String selectedMessageKey
    ) {
        Map<String, JsonNode> rawChannelMessages = new LinkedHashMap<>();
        Map<String, AsyncApiContractClosure.RefTarget> channelMessages = new LinkedHashMap<>();
        JsonNode chMsgs = channel.node().path("messages");
        if (chMsgs.isObject()) {
            chMsgs.properties().forEach(entry -> {
                rawChannelMessages.put(entry.getKey(), entry.getValue());
                channelMessages.put(entry.getKey(), closure.dereference(entry.getValue(), channel.document()));
            });
        }
        Set<String> allowedKeys;
        if (containerNode.path("messages").isArray() && !containerNode.path("messages").isEmpty()) {
            allowedKeys = new LinkedHashSet<>();
            for (JsonNode ref : containerNode.path("messages")) {
                require(ref.isObject() && ref.path("$ref").isString(),
                    "AsyncAPI 3.0 operation/reply messages entries must be $ref objects");
                String refText = ref.path("$ref").textValue();
                String key = lastRefSegment(refText);
                var singleHop = closure.followSingleRef(ref, containerDoc);
                JsonNode channelEntry = rawChannelMessages.get(key);
                require(channelEntry != null && singleHop.document().equals(channel.document())
                    && singleHop.node() == channelEntry,
                    "AsyncAPI operation/reply message reference '" + refText
                        + "' does not reference a message on channel '" + channel.channelKey() + "'");
                allowedKeys.add(key);
            }
        } else {
            allowedKeys = channelMessages.keySet();
        }
        require(allowedKeys.contains(selectedMessageKey) && channelMessages.containsKey(selectedMessageKey),
            "selected AsyncAPI message '" + selectedMessageKey + "' was not discovered on channel '"
                + channel.channelKey() + "'");
        var msgRef = channelMessages.get(selectedMessageKey);
        ObjectNode merged = applyTraits(closure, requireObject(msgRef.node(), "message " + selectedMessageKey),
            msgRef.document());
        return new MessageRef(merged, msgRef.document());
    }

    /** Applies AsyncAPI 3.0 traits via RFC 7396 JSON Merge Patch (explicit object properties override traits). */
    private static ObjectNode applyTraits(
        AsyncApiContractClosure.Resolved closure,
        ObjectNode source,
        Path doc
    ) {
        ObjectNode merged = JSON.createObjectNode();
        if (source.path("traits").isArray()) {
            for (JsonNode traitEntry : source.path("traits")) {
                var resolvedTrait = closure.dereference(traitEntry, doc);
                ObjectNode traitObj = requireObject(resolvedTrait.node(), "AsyncAPI trait");
                ObjectNode rebased = (ObjectNode) rebaseRefs(traitObj, resolvedTrait.document(), doc);
                mergePatch(merged, rebased);
            }
        }
        ObjectNode withoutTraits = source.deepCopy();
        withoutTraits.remove("traits");
        mergePatch(merged, withoutTraits);
        return merged;
    }

    /** Rebases relative $ref paths in a trait document onto the target owning document so later resolution preserves origin. */
    private static JsonNode rebaseRefs(JsonNode node, Path fromDoc, Path toDoc) {
        if (fromDoc.equals(toDoc)) {
            return node.deepCopy();
        }
        if (node.isObject()) {
            ObjectNode copy = JSON.createObjectNode();
            node.properties().forEach(entry -> {
                if ("$ref".equals(entry.getKey()) && entry.getValue().isString()) {
                    String ref = entry.getValue().textValue();
                    String[] split = ref.split("#", 2);
                    Path targetDoc = split[0].isBlank()
                        ? fromDoc
                        : fromDoc.getParent().resolve(split[0]).toAbsolutePath().normalize();
                    String filePart = targetDoc.equals(toDoc)
                        ? ""
                        : toDoc.getParent().relativize(targetDoc).toString().replace('\\', '/');
                    String fragmentPart = split.length == 2 ? "#" + split[1] : "";
                    copy.put("$ref", filePart + fragmentPart);
                } else {
                    copy.set(entry.getKey(), rebaseRefs(entry.getValue(), fromDoc, toDoc));
                }
            });
            return copy;
        }
        if (node.isArray()) {
            ArrayNode copy = JSON.createArrayNode();
            node.forEach(item -> copy.add(rebaseRefs(item, fromDoc, toDoc)));
            return copy;
        }
        return node.deepCopy();
    }

    private static void mergePatch(ObjectNode target, ObjectNode patch) {
        patch.properties().forEach(entry -> {
            String key = entry.getKey();
            JsonNode value = entry.getValue();
            if (value.isNull()) {
                target.remove(key);
            } else if (value.isObject() && target.path(key).isObject()) {
                mergePatch((ObjectNode) target.get(key), (ObjectNode) value);
            } else {
                target.set(key, value.deepCopy());
            }
        });
    }

    /** Extracts a normalized JSON Schema, supporting AsyncAPI 3.0 Multi Format Schema Objects and failing closed on Avro/Protobuf. */
    private static AsyncApiWireSchema extractJsonSchema(
        AsyncApiContractClosure.Resolved closure,
        JsonNode schemaOrMultiFormat,
        Path doc,
        String subject
    ) {
        require(schemaOrMultiFormat != null && !schemaOrMultiFormat.isMissingNode() && !schemaOrMultiFormat.isNull(),
            "AsyncAPI " + subject + " requires a schema");
        JsonNode resolved = closure.resolveFully(schemaOrMultiFormat, doc);
        require(resolved.isObject(), "AsyncAPI " + subject + " schema must be an object");
        JsonNode schemaNode = resolved;
        if (resolved.has("schemaFormat")) {
            String format = resolved.path("schemaFormat").asString("").trim().toLowerCase(Locale.ROOT);
            if (!isSupportedJsonSchemaFormat(format)) {
                throw new IllegalArgumentException(
                    "unsupported AsyncAPI schemaFormat for " + subject + ": '" + format
                        + "' (Slice 1 supports JSON Schema / AsyncAPI Schema / OpenAPI Schema only; Avro/Protobuf are rejected)");
            }
            schemaNode = resolved.path("schema");
            require(schemaNode.isObject(), "AsyncAPI Multi Format Schema Object requires an object 'schema' for " + subject);
        }
        return new AsyncApiWireSchema(AsyncApiPinnedJson.canonicalize(normalizeSchema(schemaNode)));
    }

    private static boolean isSupportedJsonSchemaFormat(String format) {
        return format.startsWith("application/vnd.aai.asyncapi")
            || format.startsWith("application/schema+json")
            || format.startsWith("application/schema+yaml")
            || format.startsWith("application/vnd.oai.openapi");
    }

    private static JsonNode normalizeSchema(JsonNode value) {
        if (value.isArray()) {
            ArrayNode result = JSON.createArrayNode();
            value.forEach(child -> result.add(normalizeSchema(child)));
            return result;
        }
        if (!value.isObject()) return value.deepCopy();
        ObjectNode result = JSON.createObjectNode();
        value.properties().forEach(entry -> {
            String keyword = entry.getKey();
            JsonNode child = entry.getValue();
            if (LITERAL_VALUE_KEYWORDS.contains(keyword)) {
                result.set(keyword, child.deepCopy());
            } else if (SCHEMA_MAP_KEYWORDS.contains(keyword) && child.isObject()) {
                ObjectNode mapCopy = JSON.createObjectNode();
                child.properties().forEach(member -> mapCopy.set(member.getKey(), normalizeSchema(member.getValue())));
                result.set(keyword, mapCopy);
            } else if (!child.isNull()) {
                result.set(keyword, normalizeSchema(child));
            }
        });
        return result;
    }

    private static void validateHeaderSourcesAgainstSchema(
        Map<String, String> headerSources,
        Optional<AsyncApiWireSchema> headersSchema
    ) {
        if (headerSources.isEmpty() || headersSchema.isEmpty()) return;
        JsonNode props = headersSchema.orElseThrow().node().path("properties");
        if (!props.isObject()) return;
        for (String header : headerSources.keySet()) {
            require(props.has(header), "headerSources references undeclared AsyncAPI message header: " + header);
        }
    }

    private static ConnectorOperationDescriptor descriptor(AsyncApiOperationPin pin) {
        return new ConnectorOperationDescriptor(
            pin.operation(),
            ConnectorOperationKind.COMMAND,
            pin.majorVersion(),
            Optional.empty(),
            Optional.of(pin.commandCapabilities()),
            Optional.empty(),
            Optional.empty(),
            Optional.of(new ConnectorOperationTypeContract(pin.inputType(), Optional.of(pin.outputType()))),
            pin.reply().map(r -> List.of(r.descriptor())).orElse(List.of()));
    }

    private static String discovery(AsyncApiContractClosure.Resolved closure) {
        ObjectNode root = JSON.createObjectNode();
        root.put("schemaVersion", 1);
        root.put("asyncapiVersion", closure.version());
        root.put("closureSha256", closure.digest());

        ArrayNode channels = root.putArray("channels");
        JsonNode channelsNode = closure.rootNode().path("channels");
        if (channelsNode.isObject()) {
            List<String> keys = new ArrayList<>();
            channelsNode.propertyNames().forEach(keys::add);
            keys.stream().sorted().forEach(key -> {
                var target = closure.dereference(channelsNode.get(key), closure.root());
                JsonNode ch = target.node();
                ObjectNode entry = channels.addObject();
                entry.put("channel", key);
                if (ch.path("address").isString()) {
                    entry.put("address", ch.path("address").textValue());
                }
                ArrayNode msgKeys = entry.putArray("messages");
                if (ch.path("messages").isObject()) {
                    List<String> names = new ArrayList<>();
                    ch.path("messages").propertyNames().forEach(names::add);
                    names.stream().sorted().forEach(msgKeys::add);
                }
            });
        }

        ArrayNode operations = root.putArray("operations");
        ArrayNode inboundEvents = root.putArray("inboundEvents");
        JsonNode opsNode = closure.rootNode().path("operations");
        if (opsNode.isObject()) {
            List<String> keys = new ArrayList<>();
            opsNode.propertyNames().forEach(keys::add);
            keys.stream().sorted().forEach(key -> {
                var ref = closure.dereference(opsNode.get(key), closure.root());
                ObjectNode op = applyTraits(closure, requireObject(ref.node(), "operation " + key), ref.document());
                String action = op.path("action").asString("").trim().toLowerCase(Locale.ROOT);
                String channelKey = op.path("channel").path("$ref").isString()
                    ? lastRefSegment(op.path("channel").path("$ref").textValue()) : "";
                ObjectNode target = "receive".equals(action) ? inboundEvents.addObject() : operations.addObject();
                target.put("operation", key);
                target.put("action", action);
                target.put("channel", channelKey);
                if ("send".equals(action)) {
                    target.put("hasReply", op.has("reply") && !op.path("reply").isNull());
                } else {
                    target.put("classification", "independentInboundEvent");
                }
            });
        }
        return AsyncApiPinnedJson.canonicalize(root) + "\n";
    }

    private static String provenance(
        String importId,
        AsyncApiContractClosure.Resolved closure,
        List<AsyncApiOperationPin> pins,
        List<AsyncApiImportConfiguration.OperationSelection> selections,
        List<AsyncApiInboundEventPin> inboundPins,
        List<AsyncApiImportConfiguration.InboundEventSelection> inboundSelections
    ) {
        ObjectNode root = JSON.createObjectNode();
        root.put("schemaVersion", 1);
        ArrayNode imports = root.putArray("imports");
        ObjectNode imported = imports.addObject();
        imported.put("sourceKind", "ASYNCAPI");
        imported.put("provider", PROVIDER_ID.value());
        imported.put("importId", importId);
        imported.put("asyncapiVersion", closure.version());
        imported.put("rootSha256", closure.rootDigest());
        imported.put("closureSha256", closure.digest());
        if (!closure.acquiredRootDigest().isBlank()) {
            imported.put("acquiredRootSha256", closure.acquiredRootDigest());
            imported.put("acquiredClosureSha256", closure.acquiredClosureDigest());
        }
        imported.put("serverHintFingerprint", AsyncApiPinnedJson.sha256(AsyncApiPinnedJson.canonicalize(
            closure.rootNode().has("servers") ? closure.rootNode().path("servers") : JSON.createObjectNode())));

        Map<String, AsyncApiImportConfiguration.OperationSelection> byIdentity = new LinkedHashMap<>();
        selections.forEach(sel -> byIdentity.put(
            ConnectorOperationKind.COMMAND.value() + ":" + sel.operation.trim() + ":" + sel.version, sel));

        ArrayNode ops = imported.putArray("operations");
        for (AsyncApiOperationPin pin : pins) {
            var sel = byIdentity.get(pin.identity());
            ObjectNode op = ops.addObject();
            op.put("operation", pin.operation());
            op.put("kind", pin.kind().value());
            op.put("majorVersion", pin.majorVersion());
            op.put("sourceOperation", sel.source.operation);
            op.put("channel", pin.channel());
            op.put("message", pin.message());
            op.put("protocol", pin.channelBinding().protocol());
            op.put("canonicalInput", pin.inputType());
            op.put("canonicalOutput", pin.outputType());
            op.put("wireInputFingerprint", pin.payloadSchema().sha256());
            op.put("requestMappingKey", pin.payloadMappingKey());
            op.put("securityConstraintFingerprint", AsyncApiPinnedJson.sha256(
                AsyncApiPinnedJson.canonicalize(pin.security().toJson())));
            op.put("providerIdempotencyKey", pin.providerIdempotencyKey()
                .map(k -> k.location().name() + ":" + k.guarantee().name() + k.target().map(t -> ":" + t).orElse(""))
                .orElse(""));
            op.put("asyncapiOperationPinFingerprint", pin.operationFingerprint());

            ArrayNode responses = op.putArray("responses");
            ObjectNode ack = responses.addObject();
            ack.put("confirmation", pin.acknowledgement().confirmation().name());
            ack.put("mappingKey", pin.acknowledgement().mappingKey());
            ack.put("wireFingerprint", pin.acknowledgement().schema().sha256());

            pin.reply().ifPresent(reply -> {
                ArrayNode callbacks = op.putArray("callbacks");
                ObjectNode cb = callbacks.addObject();
                cb.put("callback", reply.id());
                cb.put("correlationIdLocation", reply.correlationIdLocation());
                reply.addressLocation().ifPresent(addr -> cb.put("addressLocation", addr));
                cb.put("correlationCarrier", reply.correlationCarrier().name());
                cb.put("contentType", reply.contentType());
                cb.put("wireFingerprint", reply.payloadSchema().sha256());
                cb.put("canonicalInput", reply.inputType());
                cb.put("requestMappingKey", reply.payloadMappingKey());
                cb.put("securityConstraintFingerprint", AsyncApiPinnedJson.sha256(
                    AsyncApiPinnedJson.canonicalize(reply.security().toJson())));
                cb.put("sourceReplyFingerprint", reply.sourceFingerprint());
            });
        }
        if (!inboundPins.isEmpty()) {
            Map<String, AsyncApiImportConfiguration.InboundEventSelection> inboundByIdentity = new LinkedHashMap<>();
            inboundSelections.forEach(sel -> inboundByIdentity.put(sel.event.trim() + "@" + sel.version, sel));
            ArrayNode events = imported.putArray("inboundEvents");
            for (AsyncApiInboundEventPin pin : inboundPins) {
                var sel = inboundByIdentity.get(pin.identity());
                ObjectNode ev = events.addObject();
                ev.put("event", pin.event());
                ev.put("majorVersion", pin.majorVersion());
                ev.put("sourceOperation", sel.source.operation);
                ev.put("channel", pin.channel());
                ev.put("message", pin.message());
                ev.put("protocol", pin.protocol());
                ev.put("contentType", pin.contentType());
                ev.put("cloudEventsMode", pin.cloudEventsMode().name());
                ev.put("canonicalInput", pin.inputType());
                ev.put("wireInputFingerprint", pin.payloadSchema().sha256());
                ev.put("payloadMappingKey", pin.payloadMappingKey());
                ev.put("acknowledgementStatus", pin.acknowledgementStatus());
                ev.put("securityConstraintFingerprint", AsyncApiPinnedJson.sha256(
                    AsyncApiPinnedJson.canonicalize(pin.security().toJson())));
                ev.put("asyncapiInboundEventPinFingerprint", pin.eventFingerprint());
            }
        }
        return AsyncApiPinnedJson.canonicalize(root) + "\n";
    }

    private static String lastRefSegment(String ref) {
        String fragment = ref.contains("#") ? AsyncApiContractClosure.percentDecode(ref.substring(ref.indexOf('#') + 1), ref) : ref;
        int slash = fragment.lastIndexOf('/');
        require(slash >= 0 && slash < fragment.length() - 1, "invalid AsyncAPI $ref segment: " + ref);
        return fragment.substring(slash + 1).replace("~1", "/").replace("~0", "~");
    }

    private static ObjectNode requireObject(JsonNode node, String label) {
        require(node != null && node.isObject(), label + " must be an object");
        return (ObjectNode) node;
    }

    private static Optional<String> optional(String value) {
        return value == null || value.isBlank() ? Optional.empty() : Optional.of(value.trim());
    }

    private static String text(String value, String label) {
        String trimmed = value == null ? "" : value.trim();
        if (trimmed.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return trimmed;
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalArgumentException(message);
    }

    private record ChannelRef(String channelKey, ObjectNode node, Path document) {
    }

    private record MessageRef(ObjectNode node, Path document) {
    }

    record ImportedArtifacts(
        ConnectorProviderArtifactDescriptor provider,
        List<ConnectorImportResource> resources,
        String discoveryReport
    ) {
    }
}
