package org.pipelineframework.connector.asyncapi;

import java.util.Set;
import java.util.concurrent.CompletionStage;

/** Pluggable protocol transport SPI discovered via CDI or ServiceLoader by AsyncApiConnector. */
public interface AsyncApiTransportProvider<C extends AsyncApiConnection> {
    /** Normalized AsyncAPI protocol keys handled by this transport module. */
    Set<String> supportedProtocols();

    /** Concrete AsyncApiConnection subtype resolved via host ConnectionResolver. */
    Class<C> connectionType();

    /** Dispatches one validated, framed AsyncAPI message without hidden retry loops. */
    CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<C> request);
}
