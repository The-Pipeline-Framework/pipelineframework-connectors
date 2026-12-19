package org.pipelineframework.connector.asyncapi.aws;

/**
 * Broker acknowledgement disposition returned by {@link AwsSqsInboundEventAdapter} for an inbound SQS message.
 */
public enum AwsSqsInboundDisposition {
    /** Event was admitted (or cleanly deduplicated as a duplicate) and the SQS message should be deleted. */
    ACKNOWLEDGE,
    /** Event failed authentication, schema validation, or mandatory idempotency extraction; route to DLQ. */
    REJECT,
    /** Runtime or durable execution admission is temporarily unavailable; let SQS retry after visibility timeout. */
    RETRY
}
