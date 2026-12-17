package org.pipelineframework.connector.asyncapi.http;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import org.pipelineframework.connector.asyncapi.AsyncApiConnection;
import org.pipelineframework.connector.asyncapi.AsyncApiProtocol;
import org.pipelineframework.connector.http.HttpClientConnection;

/** Host-owned HTTP/CloudEvents connection adapter wrapping TPF's existing HttpClientConnection. */
public record AsyncApiHttpConnection(
    HttpClientConnection httpConnection,
    Optional<String> defaultCloudEventsSource
) implements AsyncApiConnection {
    public AsyncApiHttpConnection(HttpClientConnection httpConnection) {
        this(httpConnection, Optional.empty());
    }

    public AsyncApiHttpConnection {
        httpConnection = Objects.requireNonNull(httpConnection, "HttpClientConnection must not be null");
        defaultCloudEventsSource = Objects.requireNonNull(defaultCloudEventsSource,
            "defaultCloudEventsSource must not be null").map(String::trim).filter(v -> !v.isEmpty());
    }

    @Override
    public String protocol() {
        return AsyncApiProtocol.HTTP;
    }

    @Override
    public Set<String> securityCapabilities() {
        return httpConnection.securityCapabilities();
    }
}
