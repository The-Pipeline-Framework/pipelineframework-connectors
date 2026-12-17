package org.pipelineframework.connector.asyncapi.maven;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.maven.plugin.MojoExecutionException;
import org.apache.maven.plugins.annotations.Mojo;
import org.apache.maven.plugins.annotations.Parameter;

/** Local-only descriptive discovery of channels, send operations, and inbound receive events. Grants no authority. */
@Mojo(name = "discover", requiresProject = true, threadSafe = true)
public final class DiscoverAsyncApiMojo extends AbstractAsyncApiImportMojo {
    @Parameter(property = "asyncapi.discoveryOutput", defaultValue = "${project.build.directory}/asyncapi-discovery.json", required = true)
    private File discoveryOutput;

    @Override
    public void execute() throws MojoExecutionException {
        try {
            var loaded = load();
            String report = new AsyncApiImportEngine().discover(loaded.closure());
            Path target = discoveryOutput.toPath().toAbsolutePath().normalize();
            Files.createDirectories(target.getParent());
            Files.writeString(target, report, StandardCharsets.UTF_8);
            getLog().info("Wrote AsyncAPI discovery report to " + target);
        } catch (IOException | RuntimeException failure) {
            throw new MojoExecutionException("Unable to discover AsyncAPI operations", failure);
        }
    }
}
