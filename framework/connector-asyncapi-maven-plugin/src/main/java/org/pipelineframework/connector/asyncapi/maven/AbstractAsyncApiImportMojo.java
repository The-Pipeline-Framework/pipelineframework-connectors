package org.pipelineframework.connector.asyncapi.maven;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.maven.plugin.AbstractMojo;
import org.apache.maven.plugins.annotations.Parameter;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.dataformat.yaml.YAMLMapper;

/** Shared local-only configuration loading for AsyncAPI discover, refresh, and verify goals. */
abstract class AbstractAsyncApiImportMojo extends AbstractMojo {
    private static final ObjectMapper YAML = YAMLMapper.builder().build();

    @Parameter(property = "asyncapi.importFile", defaultValue = "${project.basedir}/asyncapi-import.yaml", required = true)
    private File importFile;

    @Parameter(property = "asyncapi.outputDirectory", defaultValue = "${project.basedir}/src/main/resources", required = true)
    private File outputDirectory;

    protected Path outputDirectory() {
        return outputDirectory.toPath().toAbsolutePath().normalize();
    }

    protected LoadedImport load() throws IOException {
        Path manifest = importFile.toPath().toAbsolutePath().normalize();
        if (!Files.isRegularFile(manifest)) {
            throw new IllegalArgumentException("AsyncAPI import file does not exist: " + manifest);
        }
        AsyncApiImportConfiguration config = YAML.readValue(Files.readAllBytes(manifest),
            AsyncApiImportConfiguration.class);
        if (config == null || config.source == null || config.source.snapshot == null
            || config.source.snapshot.isBlank()) {
            throw new IllegalArgumentException("AsyncAPI import file requires source.snapshot");
        }
        Path snapshot = manifest.getParent().resolve(config.source.snapshot).toAbsolutePath().normalize();
        AsyncApiContractClosure.Resolved closure = AsyncApiContractClosure.load(snapshot);
        return new LoadedImport(manifest, config, closure);
    }

    record LoadedImport(
        Path importFile,
        AsyncApiImportConfiguration configuration,
        AsyncApiContractClosure.Resolved closure
    ) {
    }
}
