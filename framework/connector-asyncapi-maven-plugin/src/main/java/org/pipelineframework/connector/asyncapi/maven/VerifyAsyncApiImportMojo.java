package org.pipelineframework.connector.asyncapi.maven;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;

import org.apache.maven.plugin.MojoExecutionException;
import org.apache.maven.plugins.annotations.Mojo;
import org.pipelineframework.connector.ConnectorProviderManifestLoader;
import org.pipelineframework.connector.importer.ConnectorImportWriter;

/** Offline verification that committed AsyncAPI import outputs match the local contract closure and selections. */
@Mojo(name = "verify-import", requiresProject = true, threadSafe = true)
public final class VerifyAsyncApiImportMojo extends AbstractAsyncApiImportMojo {
    @Override
    public void execute() throws MojoExecutionException {
        Path temporary = null;
        try {
            var imported = new AsyncApiImportEngine().importContract(load());
            temporary = Files.createTempDirectory("tpf-asyncapi-verify-");
            Path currentManifest = outputDirectory().resolve(ConnectorProviderManifestLoader.RESOURCE_PATH);
            if (Files.isRegularFile(currentManifest)) {
                Path copied = temporary.resolve(ConnectorProviderManifestLoader.RESOURCE_PATH);
                Files.createDirectories(copied.getParent());
                Files.copy(currentManifest, copied);
            }
            Path currentProvenance = outputDirectory().resolve(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH);
            if (Files.isRegularFile(currentProvenance)) {
                Path copied = temporary.resolve(ConnectorImportWriter.PROVENANCE_RESOURCE_PATH);
                Files.createDirectories(copied.getParent());
                Files.copy(currentProvenance, copied);
            }
            ConnectorImportWriter.write(temporary, imported.provider(), imported.resources());
            for (var resource : imported.resources()) {
                equal(temporary.resolve(resource.path()), outputDirectory().resolve(resource.path()));
            }
            if (imported.provider().inboundEvents().isEmpty()
                && Files.exists(outputDirectory().resolve(AsyncApiImportEngine.INBOUND_PIN_PATH))) {
                throw new IllegalArgumentException(
                    "Obsolete AsyncAPI inbound event catalogue present: "
                        + outputDirectory().resolve(AsyncApiImportEngine.INBOUND_PIN_PATH));
            }
            equal(temporary.resolve(ConnectorProviderManifestLoader.RESOURCE_PATH), currentManifest);
        } catch (IOException | RuntimeException failure) {
            throw new MojoExecutionException("Committed AsyncAPI import is stale; run asyncapi:refresh-import", failure);
        } finally {
            if (temporary != null) {
                try (var paths = Files.walk(temporary)) {
                    paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (IOException ignored) {
                            // Best-effort cleanup of an isolated verification directory.
                        }
                    });
                } catch (IOException ignored) {
                    // Best-effort cleanup of an isolated verification directory.
                }
            }
        }
    }

    private static void equal(Path expected, Path actual) throws IOException {
        if (!Files.isRegularFile(actual) || Files.mismatch(expected, actual) != -1) {
            throw new IllegalArgumentException("AsyncAPI import output differs: " + actual);
        }
    }
}
