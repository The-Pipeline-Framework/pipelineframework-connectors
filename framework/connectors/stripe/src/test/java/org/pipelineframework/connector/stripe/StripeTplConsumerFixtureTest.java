package org.pipelineframework.connector.stripe;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pipelineframework.command.CommandDescriptor;
import org.pipelineframework.command.CommandDuplicatePolicy;
import org.pipelineframework.command.CommandStepSupport;
import org.pipelineframework.command.InMemoryCommandEffectStore;
import org.pipelineframework.command.NativeCommandSelector;
import org.pipelineframework.config.template.PipelineTemplateConfig;
import org.pipelineframework.config.template.PipelineTemplateConfigLoader;
import org.pipelineframework.connector.CommandPolicy;
import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorBindingDefinition;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorBindingRegistry;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorProvider;
import org.pipelineframework.connector.ConnectorProviderManifestCatalog;
import org.pipelineframework.connector.ConnectorProviderManifestLoader;
import org.pipelineframework.connector.ConnectorRegistry;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.connector.QueryCapabilities;
import org.pipelineframework.connector.ResolvedConnection;
import org.pipelineframework.execution.PipelineExecutionContext;
import org.pipelineframework.execution.PipelineExecutionContextHolder;
import org.pipelineframework.orchestrator.OrchestratorMode;
import org.pipelineframework.orchestrator.PipelineOrchestratorConfig;
import org.pipelineframework.protocol.ProtocolTypeContributor;
import org.pipelineframework.query.InMemoryQueryCaptureStore;
import org.pipelineframework.query.NativeQuerySelector;
import org.pipelineframework.query.QueryStepDescriptor;
import org.pipelineframework.query.QueryStepSupport;
import org.pipelineframework.tpl.TplCompilerFrontend;

/**
 * Compiling consumer fixture proving:
 * 1. Build-time discovery of {@link StripeConnectorProvider} and {@link StripeProtocolTypeContributor}
 *    via generated {@code META-INF/pipeline/connector-providers.json} and ServiceLoader metadata.
 * 2. Real {@code pipeline.tpl} compilation and canonical v3 validation against the generated manifest.
 * 3. Runtime execution through TPF's {@link CommandStepSupport} ({@code RETURN_RECORDED} replay under
 *    changed external state + {@code AMBIGUOUS} reconciliation recovery) and {@link QueryStepSupport}
 *    ({@code QueryCaptureStore} replay under changed external state).
 */
class StripeTplConsumerFixtureTest {
    private static final StripeSecretValue TEST_API_KEY = StripeSecretValue.of("sk_test_51consumerfixture0001");

    private HttpServer server;
    private URI baseUri;
    private final AtomicReference<Function<HttpExchange, StubResponse>> handler = new AtomicReference<>();

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            StubResponse resp = handler.get().apply(exchange);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.getResponseHeaders().add("Request-Id", resp.requestId());
            byte[] bytes = resp.body().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(resp.status(), bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        baseUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    @AfterEach
    void tearDown() {
        PipelineExecutionContextHolder.clear();
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void discoversGeneratedProviderMetadataAndProtocolTypesFromClasspath() {
        ConnectorProviderManifestCatalog manifest = ConnectorProviderManifestLoader.load(
            StripeConnectorProvider.class.getClassLoader());
        var stripeArtifact = manifest.requireProvider(StripeConnectorProvider.PROVIDER_ID, 1);

        assertEquals(14, stripeArtifact.operations().size());
        long commandCount = stripeArtifact.operations().stream()
            .filter(op -> ConnectorOperationKind.COMMAND.equals(op.kind()))
            .count();
        long queryCount = stripeArtifact.operations().stream()
            .filter(op -> ConnectorOperationKind.QUERY.equals(op.kind()))
            .count();
        assertEquals(9, commandCount);
        assertEquals(5, queryCount);

        boolean serviceDiscovered = ServiceLoader.load(ConnectorProvider.class).stream()
            .anyMatch(p -> StripeConnectorProvider.class.equals(p.type()));
        assertTrue(serviceDiscovered, "StripeConnectorProvider must be discoverable via ServiceLoader");

        boolean contributorDiscovered = ServiceLoader.load(ProtocolTypeContributor.class).stream()
            .anyMatch(p -> StripeProtocolTypeContributor.class.equals(p.type()));
        assertTrue(contributorDiscovered, "StripeProtocolTypeContributor must be discoverable via ServiceLoader");
    }

    @Test
    void compilesRealPipelineTplConsumerAgainstStripeManifestAndContributedTypes(@TempDir Path tempDir) throws Exception {
        String tpl = """
            module com.acme.billing
            app "Acme Billing" via rest on function

            bind <tpf.stripe.StripeCreateCustomerRequest> = java org.pipelineframework.connector.stripe.StripeCreateCustomerRequest
            bind <tpf.stripe.StripeCustomer> = java org.pipelineframework.connector.stripe.StripeCustomer
            bind <tpf.stripe.StripeInvoiceLookup> = java org.pipelineframework.connector.stripe.StripeInvoiceLookup
            bind <tpf.stripe.StripeInvoice> = java org.pipelineframework.connector.stripe.StripeInvoice
            bind <tpf.stripe.StripeFinalizeInvoiceRequest> = java org.pipelineframework.connector.stripe.StripeFinalizeInvoiceRequest

            connector billing-stripe = stripe.api@1 (
              connection = "billing",
              accountId  = "acct_tpf_fixture"
            )

            record CustomerOnboardingResult
              customer: <tpf.stripe.StripeCustomer>

            pipeline of <tpf.stripe.StripeCustomer>: onboard-customer
              command <tpf.stripe.StripeCreateCustomerRequest> using billing-stripe.create.customer@1 (
                id = com.acme.billing.CustomerCommandId,
                duplicates = returnRecorded
              ) as "Create Stripe customer"

            pipeline of <tpf.stripe.StripeInvoice>: inspect-invoice
              query <tpf.stripe.StripeInvoiceLookup> using billing-stripe.get.invoice@1 (
                capture = [invoiceId]
              ) as "Fetch Stripe invoice"
            """;
        Path tplFile = tempDir.resolve("pipeline.tpl");
        Files.writeString(tplFile, tpl, StandardCharsets.UTF_8);

        TplCompilerFrontend.TplCompilationResult compiled = TplCompilerFrontend.compile(tplFile);
        assertNotNull(compiled.document());

        PipelineTemplateConfig loaded = new PipelineTemplateConfigLoader().load(tplFile);
        assertNotNull(loaded);
        assertEquals("Acme Billing", loaded.appName());
        assertTrue(loaded.pipelines().containsKey("onboard-customer"));
        assertTrue(loaded.pipelines().containsKey("inspect-invoice"));
    }

    @Test
    void preservesCommandEffectStoreReturnRecordedAndAmbiguousReconciliationAndQueryCaptureReplay() {
        var bindingName = ConnectorBindingName.of("billing-stripe");
        ConnectorBindingDefinition bindingDef = new ConnectorBindingDefinition(
            bindingName,
            StripeConnectorProvider.PROVIDER_ID,
            1,
            new ConnectorConfigurationDocument(Map.of(
                "connection", "billing",
                "accountId", "acct_tpf_fixture")));
        ConnectorBindingRegistry bindings = ConnectorBindingRegistry.fromProviders(
            List.of(bindingDef), List.of(new StripeConnectorProvider()));

        HttpClient httpClient = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
        ConnectionResolver resolver = new ConnectionResolver() {
            @Override
            @SuppressWarnings("unchecked")
            public <C extends ResolvedConnection> CompletionStage<C> resolve(ConnectionResolutionRequest<C> request) {
                return CompletableFuture.completedFuture((C) AuthenticatedStripeConnection.of(
                    httpClient, TEST_API_KEY, Optional.empty(), baseUri, Optional.empty(), Optional.of("acct_tpf_fixture")));
            }
        };
        ConnectorRuntimeContext runtimeCtx = ConnectorRuntimeContext.of(
            "consumer-fixture", Runnable::run, Clock.systemUTC(), Optional.of(resolver));
        bindings.start(runtimeCtx).toCompletableFuture().join();

        try {
            var effectStore = new InMemoryCommandEffectStore();
            var commandSupport = new CommandStepSupport(
                new ConnectorRegistry(List.of()),
                bindings,
                runtimeCtx,
                List.of(effectStore),
                orchestratorConfig());

            PipelineExecutionContextHolder.set(new PipelineExecutionContext(
                "tenant-acme", "exec-stripe-1", "pipe-billing", "v1", "1.0.0", 0,
                Optional.of("corr-1"), Optional.empty()));

            // 1. RETURN_RECORDED replay under changed external state
            AtomicInteger postCount = new AtomicInteger();
            var createReq = new StripeCreateCustomerRequest("owner@acme.test", "Acme Corp", "Pro", List.of());
            handler.set(exchange -> {
                if ("POST".equals(exchange.getRequestMethod()) && "/v1/customers".equals(exchange.getRequestURI().getPath())) {
                    int call = postCount.incrementAndGet();
                    if (call == 1) {
                        return new StubResponse(200, "req_c1", """
                            {"id":"cus_original_01","email":"owner@acme.test","name":"Acme Corp","livemode":false}
                            """);
                    }
                    // External state changed: would return a different customer if mistakenly re-dispatched
                    return new StubResponse(200, "req_c2", """
                        {"id":"cus_mutated_99","email":"changed@acme.test","name":"Mutated","livemode":false}
                        """);
                }
                return new StubResponse(500, "req_err", "{}");
            });

            CommandDescriptor createDesc = CommandDescriptor.nativeCommand(
                "CreateStripeCustomer",
                new NativeCommandSelector(
                    Optional.of(bindingName),
                    new ConnectorOperationIdentity(
                        StripeConnectorProvider.PROVIDER_ID, "create.customer", ConnectorOperationKind.COMMAND, 1),
                    1,
                    CommandPolicy.none()),
                StripeCreateCustomerRequest.class.getName(),
                StripeCustomer.class.getName(),
                "CustomerCommandId",
                CommandDuplicatePolicy.RETURN_RECORDED,
                Map.of());

            StripeCustomer first = commandSupport
                .<StripeCreateCustomerRequest, StripeCustomer>execute(createDesc, (d, input) -> "cmd-cust-acme-1", createReq)
                .await().indefinitely();
            assertEquals("cus_original_01", first.customerId());
            assertEquals(1, postCount.get());

            // Replay same command after external state changed -> MUST return recorded without hitting Stripe
            StripeCustomer replayed = commandSupport
                .<StripeCreateCustomerRequest, StripeCustomer>execute(createDesc, (d, input) -> "cmd-cust-acme-1", createReq)
                .await().indefinitely();
            assertEquals("cus_original_01", replayed.customerId());
            assertEquals(1, postCount.get(), "RETURN_RECORDED replay must not re-dispatch to Stripe");

            // 2. AMBIGUOUS -> read-only reconcile recovery via CommandStepSupport
            AtomicInteger ambiguousPostCount = new AtomicInteger();
            AtomicInteger reconcileGetCount = new AtomicInteger();
            var ambigReq = new StripeCreateCustomerRequest("ambig@acme.test", "Ambig Corp", null, List.of());
            String ambigSha = StripeWireCodec.canonicalInputSha256(ambigReq);
            handler.set(exchange -> {
                String path = exchange.getRequestURI().getPath();
                if ("POST".equals(exchange.getRequestMethod()) && "/v1/customers".equals(path)) {
                    ambiguousPostCount.incrementAndGet();
                    return new StubResponse(503, "req_503", "{\"error\":{\"type\":\"api_error\"}}");
                }
                if ("GET".equals(exchange.getRequestMethod()) && "/v1/customers/search".equals(path)) {
                    reconcileGetCount.incrementAndGet();
                    return new StubResponse(200, "req_search_1", """
                        {"data":[{"id":"cus_recovered_77","email":"ambig@acme.test","name":"Ambig Corp","livemode":false,
                          "metadata":{"tpf_command_id":"cmd-ambig-77","tpf_occurrence_id":"cmd-ambig-77","tpf_request_sha256":"%s"}}]}
                        """.formatted(ambigSha));
                }
                return new StubResponse(404, "req_404", "{}");
            });

            // First execution hits 503 -> recorded as AMBIGUOUS (throws CommandOutcomeException)
            assertThrows(RuntimeException.class, () -> commandSupport
                .<StripeCreateCustomerRequest, StripeCustomer>execute(createDesc, (d, input) -> "cmd-ambig-77", ambigReq)
                .await().indefinitely());
            assertEquals(1, ambiguousPostCount.get());
            assertEquals(0, reconcileGetCount.get());

            // Re-executing same logical command triggers read-only reconcile() -> settles without second POST!
            StripeCustomer recovered = commandSupport
                .<StripeCreateCustomerRequest, StripeCustomer>execute(createDesc, (d, input) -> "cmd-ambig-77", ambigReq)
                .await().indefinitely();
            assertEquals("cus_recovered_77", recovered.customerId());
            assertEquals(1, ambiguousPostCount.get(), "Reconciliation must NOT re-POST to Stripe");
            assertEquals(1, reconcileGetCount.get(), "Reconciliation must perform read-only lookup");

            // 3. QueryCaptureStore replay under changed external state
            var captureStore = new InMemoryQueryCaptureStore();
            var querySupport = new QueryStepSupport(List.of(), List.of(captureStore), bindings);
            AtomicInteger invoiceGetCount = new AtomicInteger();
            handler.set(exchange -> {
                int call = invoiceGetCount.incrementAndGet();
                if (call == 1) {
                    return new StubResponse(200, "req_inv_1", """
                        {"id":"in_cap_1","customer":"cus_original_01","status":"open","amount_due":4900,
                         "amount_paid":0,"amount_remaining":4900,"currency":"usd","livemode":false}
                        """);
                }
                return new StubResponse(404, "req_inv_gone", "{\"error\":{\"type\":\"invalid_request_error\"}}");
            });

            QueryStepDescriptor invDesc = QueryStepDescriptor.nativeQuery(
                "FetchStripeInvoice",
                StripeInvoiceLookup.class.getName(),
                StripeInvoice.class.getName(),
                "ONE_TO_ONE",
                new NativeQuerySelector(
                    bindingName,
                    new ConnectorOperationIdentity(
                        StripeConnectorProvider.PROVIDER_ID, "get.invoice", ConnectorOperationKind.QUERY, 1),
                    1),
                Map.of(),
                List.of("invoiceId"),
                QueryCapabilities.cacheable(),
                Optional.empty());

            StripeInvoice captured = querySupport.queryOneToOne(
                invDesc, new StripeInvoiceLookup("in_cap_1"), StripeInvoice.class).await().indefinitely();
            assertEquals("in_cap_1", captured.invoiceId());
            assertEquals(4900L, captured.amountDueMinor());
            assertEquals(1, invoiceGetCount.get());

            StripeInvoice replayedInv = querySupport.queryOneToOne(
                invDesc, new StripeInvoiceLookup("in_cap_1"), StripeInvoice.class).await().indefinitely();
            assertEquals(captured, replayedInv);
            assertEquals(1, invoiceGetCount.get(), "QueryCaptureStore replay must not re-query changed external state");
        } finally {
            bindings.stop(runtimeCtx).toCompletableFuture().join();
        }
    }

    private static PipelineOrchestratorConfig orchestratorConfig() {
        return (PipelineOrchestratorConfig) Proxy.newProxyInstance(
            PipelineOrchestratorConfig.class.getClassLoader(),
            new Class<?>[] { PipelineOrchestratorConfig.class },
            (proxy, method, args) -> {
                if ("mode".equals(method.getName())) {
                    return OrchestratorMode.QUEUE_ASYNC;
                }
                if (method.getReturnType() == boolean.class) {
                    return false;
                }
                if (method.getReturnType() == int.class) {
                    return 0;
                }
                return null;
            });
    }

    private record StubResponse(int status, String requestId, String body) {
    }
}
