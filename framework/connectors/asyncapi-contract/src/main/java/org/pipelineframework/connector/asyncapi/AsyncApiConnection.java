package org.pipelineframework.connector.asyncapi;

import java.util.Optional;
import java.util.Set;

import org.pipelineframework.connector.ResolvedConnection;

/** Host-owned connection resolved via ConnectionResolver for one AsyncAPI transport protocol. */
public interface AsyncApiConnection extends ResolvedConnection {
    /** Normalized AsyncAPI protocol identifier (e.g. http, eventbridge, sqs, sqs-fifo, sns, sns-fifo, kafka). */
    String protocol();

    /** Security scheme names that this host connection is authorised to satisfy. */
    Set<String> securityCapabilities();

    /** Default CloudEvents source URI used when the operation pin declares source: APPLICATION_BOUND. */
    default Optional<String> defaultCloudEventsSource() {
        return Optional.empty();
    }
}
