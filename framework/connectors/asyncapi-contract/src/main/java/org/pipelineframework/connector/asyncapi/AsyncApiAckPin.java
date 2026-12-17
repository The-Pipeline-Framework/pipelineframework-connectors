package org.pipelineframework.connector.asyncapi;

import java.util.Objects;

import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.ConnectorProviderId;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Honest broker acknowledgement pin for an outbound AsyncAPI Command. */
public record AsyncApiAckPin(
    CommandMachineConfirmation confirmation,
    String mappingKey,
    AsyncApiWireSchema schema
) {
    /** Normalized broker receipt JSON Schema emitted by AsyncAPI transport providers. */
    public static final AsyncApiWireSchema DEFAULT_RECEIPT_SCHEMA = new AsyncApiWireSchema("""
        {
          "additionalProperties": false,
          "properties": {
            "accepted": {"type": "boolean"},
            "brokerMessageId": {"type": "string"},
            "offset": {"type": "integer"},
            "partition": {"type": "integer"},
            "sequenceNumber": {"type": "string"}
          },
          "required": ["accepted", "brokerMessageId"],
          "type": "object"
        }
        """);

    public AsyncApiAckPin {
        confirmation = Objects.requireNonNull(confirmation, "AsyncAPI acknowledgement confirmation must not be null");
        if (confirmation != CommandMachineConfirmation.SUBMITTED
            && confirmation != CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED) {
            throw new IllegalArgumentException(
                "AsyncAPI send acknowledgement confirmation must be SUBMITTED or PROVIDER_ACKNOWLEDGED, got: "
                    + confirmation);
        }
        mappingKey = ConnectorProviderId.of(mappingKey).value();
        schema = Objects.requireNonNull(schema, "AsyncAPI acknowledgement schema must not be null");
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("confirmation", confirmation.name());
        node.put("mapping", mappingKey);
        node.set("schema", schema.node());
        node.put("schemaFingerprint", schema.sha256());
        return node;
    }

    public static AsyncApiAckPin fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI acknowledgement pin must be an object");
        }
        return new AsyncApiAckPin(
            CommandMachineConfirmation.valueOf(node.path("confirmation").asString("")),
            node.path("mapping").asString(""),
            new AsyncApiWireSchema(
                AsyncApiPinnedJson.canonicalize(node.path("schema")),
                node.path("schemaFingerprint").asString("")));
    }
}
