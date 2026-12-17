package org.pipelineframework.connector.asyncapi;

/** Broker-level disposition after admitting a correlated AsyncAPI reply message into Await. */
public enum AsyncApiReplyDisposition {
    /** Message was admitted (or is an idempotent duplicate of a completed interaction) and should be deleted/committed. */
    ACKNOWLEDGE,
    /** Message failed authentication, correlation, or pinned schema validation and should be rejected or dead-lettered. */
    REJECT,
    /** Transient coordination or authentication failure; broker should retain the message for redelivery. */
    RETRY
}
