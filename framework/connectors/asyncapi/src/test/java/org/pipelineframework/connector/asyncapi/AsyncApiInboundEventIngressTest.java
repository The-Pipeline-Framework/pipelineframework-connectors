package org.pipelineframework.connector.asyncapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.inject.Instance;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.connector.AuthenticatedInboundEvent;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorInboundEventIdentity;
import org.pipelineframework.connector.ConnectorProviderArtifactDescriptor;
import org.pipelineframework.connector.ConnectorProviderArtifacts;
import org.pipelineframework.connector.ConnectorProviderDescriptor;
import org.pipelineframework.connector.ConnectorProviderManifestLoader;
import org.pipelineframework.connector.ConnectorProviderVersion;
import org.pipelineframework.connector.InboundEventAuthenticationRequest;
import org.pipelineframework.connector.InboundEventAuthenticator;
import org.pipelineframework.connector.InboundEventIdempotencyExtractor;
import org.pipelineframework.event.InboundEventAdmissionService;
import org.pipelineframework.event.InboundEventHandler;
import org.pipelineframework.event.InboundEventIngressProvider;
import org.pipelineframework.event.InboundEventResource;
import org.pipelineframework.event.InboundEventSelection;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;

class AsyncApiInboundEventIngressTest {
    private static final String SHA = "e".repeat(64);

    public record InvoicePaid(String invoiceId, int amountCents) {}

    public static class TestAuthenticator implements InboundEventAuthenticator {
        @Override
        public java.util.concurrent.CompletionStage<Optional<AuthenticatedInboundEvent>> authenticate(
            InboundEventAuthenticationRequest request
        ) {
            return CompletableFuture.completedFuture(Optional.of(new AuthenticatedInboundEvent("tenant-1", "billing")));
        }
    }

    @TempDir
    Path tempDir;

    @Test
    @SuppressWarnings("unchecked")
    void admitsStructuredCloudEventsAndRejectsInvalidOrUnauthenticatedAsyncApiInboundEvents() throws Exception {
        var schema = new AsyncApiWireSchema("""
            {"type":"object","properties":{"invoiceId":{"type":"string"},"amountCents":{"type":"integer"}},"required":["invoiceId","amountCents"],"additionalProperties":false}
            """);
        var pin = new AsyncApiInboundEventPin(
            "invoice.paid", 1, InvoicePaid.class.getName(), "invoiceEvents", "invoicePaid",
            "http", "application/json", AsyncApiCloudEventsPin.Mode.STRUCTURED, schema,
            "asyncapi.event.invoice.paid.payload",
            new AsyncApiSecurityConstraint(List.of(new AsyncApiSecurityRequirement("hmac", "httpApiKey", List.of()))),
            Optional.of(new AsyncApiIdempotencyKeyPin(
                AsyncApiIdempotencyKeyPin.Location.CLOUDEVENTS_ID, Optional.empty(),
                AsyncApiIdempotencyKeyPin.Guarantee.CONSUMER_PROPAGATED, AsyncApiIdempotencyKeyPin.Transform.RAW)),
            202, SHA);

        Path meta = tempDir.resolve("META-INF/pipeline");
        Files.createDirectories(meta);
        var providerArtifact = new ConnectorProviderArtifactDescriptor(
            new ConnectorProviderDescriptor(AsyncApiConnector.PROVIDER_ID, new ConnectorProviderVersion(1, 0), Optional.empty()),
            List.of(), List.of(), List.of(pin.descriptor()));
        Files.writeString(tempDir.resolve("META-INF/pipeline/connector-providers.json"),
            ConnectorProviderArtifacts.json(ConnectorProviderArtifacts.manifestFromArtifacts(List.of(providerArtifact))));
        Files.writeString(meta.resolve("asyncapi-inbound-events.json"), new AsyncApiInboundEventCatalog(List.of(pin)).json());

        var selection = new InboundEventSelection(
            ConnectorBindingName.of("billing"),
            new ConnectorInboundEventIdentity(AsyncApiConnector.PROVIDER_ID, "invoice.paid", 1),
            1, InvoicePaid.class.getName(), InvoicePaid.class.getName(),
            TestAuthenticator.class.getName(), Optional.empty());
        InboundEventHandler handler = mock(InboundEventHandler.class);
        when(handler.selection()).thenReturn(selection);
        when(handler.admit(eq(new InvoicePaid("inv-42", 1500)), eq("tenant-1"), eq("ce-inv-42")))
            .thenReturn(Uni.createFrom().item(new RunAsyncAcceptedDto("exec-1", false, "/status/exec-1", 100L)));

        Instance<InboundEventHandler> handlers = mock(Instance.class);
        when(handlers.stream()).thenAnswer(ignored -> Stream.of(handler));
        var provider = new AsyncApiInboundEventIngressProvider();
        Instance<InboundEventIngressProvider> providers = mock(Instance.class);
        when(providers.stream()).thenAnswer(ignored -> Stream.of(provider));
        Instance<InboundEventAuthenticator> authenticators = mock(Instance.class);
        Instance<TestAuthenticator> selectedAuth = mock(Instance.class);
        TestAuthenticator authenticator = mock(TestAuthenticator.class);
        when(authenticators.select(TestAuthenticator.class)).thenReturn(selectedAuth);
        when(selectedAuth.get()).thenReturn(authenticator);
        Instance<InboundEventIdempotencyExtractor> extractors = mock(Instance.class);

        var service = new InboundEventAdmissionService(handlers, providers, authenticators, extractors);
        var resource = new InboundEventResource(service);

        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try (var loader = new URLClassLoader(new URL[]{tempDir.toUri().toURL()}, original)) {
            Thread.currentThread().setContextClassLoader(loader);

            HttpHeaders headers = mock(HttpHeaders.class);
            when(headers.getMediaType()).thenReturn(MediaType.valueOf("application/cloudevents+json"));
            when(headers.getRequestHeaders()).thenReturn(new MultivaluedHashMap<>());

            // 1. Unauthenticated -> 401
            when(authenticator.authenticate(any())).thenReturn(CompletableFuture.completedFuture(Optional.empty()));
            var unauth = resource.receive("billing", "invoice.paid", headers,
                new ByteArrayInputStream("{}".getBytes(StandardCharsets.UTF_8))).await().atMost(Duration.ofSeconds(5));
            assertEquals(401, unauth.getStatus());
            verify(handler, never()).admit(any(), any(), any());

            // 2. Authenticated valid structured CloudEvent -> 202 + canonical InvoicePaid + ce id
            when(authenticator.authenticate(any())).thenReturn(CompletableFuture.completedFuture(
                Optional.of(new AuthenticatedInboundEvent("tenant-1", "billing"))));
            String validCe = """
                {"specversion":"1.0","id":"ce-inv-42","type":"com.acme.invoice.paid","source":"urn:billing","data":{"invoiceId":"inv-42","amountCents":1500}}
                """;
            var ok = resource.receive("billing", "invoice.paid", headers,
                new ByteArrayInputStream(validCe.getBytes(StandardCharsets.UTF_8))).await().atMost(Duration.ofSeconds(5));
            assertEquals(202, ok.getStatus());
            verify(handler).admit(new InvoicePaid("inv-42", 1500), "tenant-1", "ce-inv-42");

            // 3. Schema violation (missing amountCents) -> 400
            String badCe = """
                {"specversion":"1.0","id":"ce-inv-43","type":"com.acme.invoice.paid","source":"urn:billing","data":{"invoiceId":"inv-43"}}
                """;
            var bad = resource.receive("billing", "invoice.paid", headers,
                new ByteArrayInputStream(badCe.getBytes(StandardCharsets.UTF_8))).await().atMost(Duration.ofSeconds(5));
            assertEquals(400, bad.getStatus());
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }
}
