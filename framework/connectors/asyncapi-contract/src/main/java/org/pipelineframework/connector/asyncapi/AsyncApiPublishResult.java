package org.pipelineframework.connector.asyncapi;

import java.util.List;
import java.util.Objects;

import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandReference;
import tools.jackson.databind.JsonNode;

/** Honest transport-level result of one AsyncAPI publish dispatch attempt. */
public sealed interface AsyncApiPublishResult
    permits AsyncApiPublishResult.Accepted, AsyncApiPublishResult.RetryableFailure,
        AsyncApiPublishResult.TerminalFailure, AsyncApiPublishResult.Ambiguous {

    /** Canonical durable CommandReference kind for a broker-assigned message or event identifier. */
    String BROKER_MESSAGE_REFERENCE_KIND = "asyncapi.broker.message";

    record Accepted(
        JsonNode normalizedReceipt,
        CommandMachineConfirmation confirmation,
        List<CommandReference> references
    ) implements AsyncApiPublishResult {
        public Accepted {
            normalizedReceipt = Objects.requireNonNull(normalizedReceipt, "normalizedReceipt must not be null").deepCopy();
            confirmation = Objects.requireNonNull(confirmation, "confirmation must not be null");
            if (confirmation != CommandMachineConfirmation.SUBMITTED
                && confirmation != CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED) {
                throw new IllegalArgumentException(
                    "AsyncAPI transport confirmation must be SUBMITTED or PROVIDER_ACKNOWLEDGED");
            }
            references = List.copyOf(Objects.requireNonNull(references, "references must not be null"));
        }
    }

    record RetryableFailure(String code) implements AsyncApiPublishResult {
        public RetryableFailure {
            code = requireCode(code);
        }
    }

    record TerminalFailure(String code) implements AsyncApiPublishResult {
        public TerminalFailure {
            code = requireCode(code);
        }
    }

    record Ambiguous(String code) implements AsyncApiPublishResult {
        public Ambiguous {
            code = requireCode(code);
        }
    }

    private static String requireCode(String value) {
        String code = Objects.requireNonNull(value, "AsyncAPI outcome code must not be null").trim();
        if (!code.matches("[a-z][a-z0-9-]{0,127}")) {
            throw new IllegalArgumentException("invalid AsyncAPI outcome code: " + value);
        }
        return code;
    }
}
