package org.pipelineframework.connector.asyncapi.maven;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.apache.maven.plugin.AbstractMojo;
import org.apache.maven.plugin.MojoExecutionException;
import org.apache.maven.plugins.annotations.Mojo;
import org.apache.maven.plugins.annotations.Parameter;
import org.pipelineframework.connector.importer.ContractAcquisition;

/** Explicit network-capable goal that vendors a bounded HTTPS AsyncAPI 3.0 contract closure locally. */
@Mojo(name = "acquire", requiresProject = false, threadSafe = false)
public final class AcquireAsyncApiMojo extends AbstractMojo {
    @Parameter(property = "asyncapi.source", required = true)
    private String source;

    @Parameter(property = "asyncapi.snapshot", required = true)
    private File snapshot;

    @Parameter(property = "asyncapi.allowedOrigins")
    private List<String> allowedOrigins = List.of();

    @Parameter(property = "asyncapi.timeout", defaultValue = "PT30S")
    private String timeout = "PT30S";

    @Override
    public void execute() throws MojoExecutionException {
        try {
            Duration requestTimeout = Duration.parse(timeout);
            HttpClient client = HttpClient.newBuilder()
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(requestTimeout)
                .build();
            Set<String> origins = new LinkedHashSet<>(allowedOrigins == null ? List.of() : allowedOrigins);
            ContractAcquisition.Acquisition result = ContractAcquisition.acquire(
                URI.create(source),
                snapshot.toPath(),
                origins,
                uri -> fetch(client, uri, requestTimeout),
                "AsyncAPI");
            getLog().info("Acquired AsyncAPI contract closure (" + result.documents().size()
                + " document(s), closureSha256=" + result.originalClosureSha256() + ")");
        } catch (IOException | InterruptedException | RuntimeException failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new MojoExecutionException("Unable to acquire AsyncAPI contract closure", failure);
        }
    }

    static byte[] fetch(HttpClient client, URI uri, Duration timeout) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(uri).timeout(timeout).GET().build();
        HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        try (InputStream body = response.body()) {
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IOException("AsyncAPI contract fetch returned HTTP " + response.statusCode() + " for " + uri);
            }
            byte[] bytes = body.readNBytes(ContractAcquisition.MAX_DOCUMENT_BYTES + 1);
            if (bytes.length > ContractAcquisition.MAX_DOCUMENT_BYTES) {
                throw new IOException("AsyncAPI contract response exceeds maximum size ("
                    + ContractAcquisition.MAX_DOCUMENT_BYTES + " bytes) for " + uri);
            }
            return bytes;
        }
    }
}
