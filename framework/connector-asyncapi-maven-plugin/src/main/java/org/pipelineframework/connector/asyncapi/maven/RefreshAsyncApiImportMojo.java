package org.pipelineframework.connector.asyncapi.maven;

import java.io.IOException;

import org.apache.maven.plugin.MojoExecutionException;
import org.apache.maven.plugins.annotations.Mojo;
import org.pipelineframework.connector.importer.ConnectorImportWriter;

/** Refreshes explicitly selected AsyncAPI 3.0 operations into committed release-pinned Connector metadata. */
@Mojo(name = "refresh-import", requiresProject = true, threadSafe = false)
public final class RefreshAsyncApiImportMojo extends AbstractAsyncApiImportMojo {
    @Override
    public void execute() throws MojoExecutionException {
        try {
            var imported = new AsyncApiImportEngine().importContract(load());
            ConnectorImportWriter.write(outputDirectory(), imported.provider(), imported.resources());
            getLog().info("Imported " + imported.provider().operations().size()
                + " AsyncAPI operation(s) into release-pinned capabilities");
        } catch (IOException | RuntimeException failure) {
            throw new MojoExecutionException("Unable to refresh AsyncAPI capability import", failure);
        }
    }
}
