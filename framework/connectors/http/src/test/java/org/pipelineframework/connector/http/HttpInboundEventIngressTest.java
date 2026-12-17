package org.pipelineframework.connector.http;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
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

class HttpInboundEventIngressTest {
    private static final String SHA = "d".repeat(64);

    public record PaymentSettled(String eventId, String paymentId) {}

    public static class TestAuthenticator implements InboundEventAuthenticator {
        @Override
        public java.util.concurrent.CompletionStage<Optional<AuthenticatedInboundEvent>> authenticate(
            InboundEventAuthenticationRequest request
        ) {
            return CompletableFuture.completedFuture(Optional.of(new AuthenticatedInboundEvent("tenant-pay", "psp")));
        }
    }

    @TempDir
    Path tempDir;

    @Test
    @SuppressWarnings("unchecked")
    void admitsPinnedOpenApiWebhookThroughSharedInboundEventResource() throws Exception {
        var schema = new HttpWireSchema("""
            {"type":"object","properties":{"eventId":{"type":"string"},"paymentId":{"type":"string"}},"required":["eventId","paymentId"],"additionalProperties":false}
            """);
        var pin = new HttpInboundEventPin(
            "payment.settled", 1, PaymentSettled.class.getName(), "paymentSettled",
            "POST", "application/json", schema, "http.event.payment.settled.payload",
            new HttpSecurityConstraint(List.of(new HttpSecurityRequirement(
                "webhookSig", List.of(), List.of(new HttpAuthorizationTarget(HttpParameterLocation.HEADER, "X-Signature"))))),
            Optional.empty(), Optional.of("/eventId"), 202, SHA);

        Path meta = tempDir.resolve("META-INF/pipeline");
        Files.createDirectories(meta);
        var providerArtifact = new ConnectorProviderArtifactDescriptor(
            new ConnectorProviderDescriptor(HttpConnector.PROVIDER_ID, new ConnectorProviderVersion(1, 0), Optional.empty()),
            List.of(), List.of(), List.of(pin.descriptor()));
        Files.writeString(tempDir.resolve("META-INF/pipeline/connector-providers.json"),
            ConnectorProviderArtifacts.json(ConnectorProviderArtifacts.manifestFromArtifacts(List.of(providerArtifact))));
        Files.writeString(meta.resolve("http-inbound-events.json"), new HttpInboundEventCatalog(List.of(pin)).json());

        var selection = new InboundEventSelection(
            ConnectorBindingName.of("psp"),
            new ConnectorInboundEventIdentity(HttpConnector.PROVIDER_ID, "payment.settled", 1),
            1, PaymentSettled.class.getName(), PaymentSettled.class.getName(),
            TestAuthenticator.class.getName(), Optional.empty());
        InboundEventHandler handler = mock(InboundEventHandler.class);
        when(handler.selection()).thenReturn(selection);
        when(handler.admit(eq(new PaymentSettled("evt-99", "pay-1")), eq("tenant-pay"), eq("evt-99")))
            .thenReturn(Uni.createFrom().item(new RunAsyncAcceptedDto("exec-pay-1", false, "/status/exec-pay-1", 100L)));

        Instance<InboundEventHandler> handlers = mock(Instance.class);
        when(handlers.stream()).thenAnswer(ignored -> Stream.of(handler));
        var provider = new HttpInboundEventIngressProvider();
        Instance<InboundEventIngressProvider> providers = mock(Instance.class);
        when(providers.stream()).thenAnswer(ignored -> Stream.of(provider));
        Instance<InboundEventAuthenticator> authenticators = mock(Instance.class);
        Instance<TestAuthenticator> selectedAuth = mock(Instance.class);
        TestAuthenticator authenticator = mock(TestAuthenticator.class);
        when(authenticators.select(TestAuthenticator.class)).thenReturn(selectedAuth);
        when(selectedAuth.get()).thenReturn(authenticator);
        when(authenticator.authenticate(any())).thenReturn(CompletableFuture.completedFuture(
            Optional.of(new AuthenticatedInboundEvent("tenant-pay", "psp"))));
        Instance<InboundEventIdempotencyExtractor> extractors = mock(Instance.class);

        var service = new InboundEventAdmissionService(handlers, providers, authenticators, extractors);
        var resource = new InboundEventResource(service);

        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try (var loader = new URLClassLoader(new URL[]{tempDir.toUri().toURL()}, original)) {
            Thread.currentThread().setContextClassLoader(loader);

            HttpHeaders headers = mock(HttpHeaders.class);
            when(headers.getMediaType()).thenReturn(MediaType.APPLICATION_JSON_TYPE);
            var reqHeaders = new MultivaluedHashMap<String, String>();
            reqHeaders.putSingle("X-Signature", "sig-ok");
            when(headers.getRequestHeaders()).thenReturn(reqHeaders);

            String payload = "{\"eventId\":\"evt-99\",\"paymentId\":\"pay-1\"}";
            var response = resource.receive("psp", "payment.settled", headers,
                new ByteArrayInputStream(payload.getBytes(StandardCharsets.UTF_8))).await().atMost(Duration.ofSeconds(5));
            assertEquals(202, response.getStatus());
            verify(handler).admit(new PaymentSettled("evt-99", "pay-1"), "tenant-pay", "evt-99");
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }

        // Verify array-index pointer extraction and lowercase method normalization in convenience constructor
        var arraySchema = new HttpWireSchema("""
            {"type":"object","properties":{"items":{"type":"array","items":{"type":"object","properties":{"id":{"type":"string"}}}}}}
            """);
        var arrayPin = new HttpInboundEventPin(
            "batch.settled", 1, PaymentSettled.class.getName(), "batchSettled",
            "post", "APPLICATION/JSON", arraySchema, "http.event.batch.payload",
            HttpSecurityConstraint.none(), Optional.empty(), Optional.of("/items/0/id"), 202, SHA);
        assertEquals("POST", arrayPin.method());
        assertEquals("application/json", arrayPin.mediaType());
        Path arrDir = tempDir.resolve("arr");
        Files.createDirectories(arrDir.resolve("META-INF/pipeline"));
        var arrProvider = new ConnectorProviderArtifactDescriptor(
            new ConnectorProviderDescriptor(HttpConnector.PROVIDER_ID, new ConnectorProviderVersion(1, 0), Optional.empty()),
            List.of(), List.of(), List.of(arrayPin.descriptor()));
        Files.writeString(arrDir.resolve("META-INF/pipeline/connector-providers.json"),
            ConnectorProviderArtifacts.json(ConnectorProviderArtifacts.manifestFromArtifacts(List.of(arrProvider))));
        Files.writeString(arrDir.resolve("META-INF/pipeline/http-inbound-events.json"),
            new HttpInboundEventCatalog(List.of(arrayPin)).json());
        try (var arrLoader = new URLClassLoader(new URL[]{arrDir.toUri().toURL()}, original)) {
            var arrSelection = new InboundEventSelection(
                ConnectorBindingName.of("psp"),
                new ConnectorInboundEventIdentity(HttpConnector.PROVIDER_ID, "batch.settled", 1),
                1, PaymentSettled.class.getName(), PaymentSettled.class.getName(),
                TestAuthenticator.class.getName(), Optional.empty());
            var extracted = provider.extractPinnedIdempotencyKey(arrSelection, "application/json", java.util.Map.of(),
                "{\"items\":[{\"id\":\"arr-evt-1\"}]}".getBytes(StandardCharsets.UTF_8), arrLoader);
            assertEquals(Optional.of("arr-evt-1"), extracted);
        }
    }
}
