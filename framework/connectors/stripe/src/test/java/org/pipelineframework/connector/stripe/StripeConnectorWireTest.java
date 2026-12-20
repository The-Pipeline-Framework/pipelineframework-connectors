package org.pipelineframework.connector.stripe;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.CommandDispatchIdentity;
import org.pipelineframework.connector.CommandInvocation;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandOperation;
import org.pipelineframework.connector.CommandOutcome;
import org.pipelineframework.connector.CommandReconciliationInvocation;
import org.pipelineframework.connector.CommandReconciliationResult;
import org.pipelineframework.connector.CommandRecoveryBinding;
import org.pipelineframework.connector.CommandRecoveryTarget;
import org.pipelineframework.connector.CommandReferencePurpose;
import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorConfigSchema;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorConfigurationSnapshot;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorInvocationTarget;
import org.pipelineframework.connector.ConnectorOperation;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.connector.QueryInvocation;
import org.pipelineframework.connector.QueryOperation;
import org.pipelineframework.connector.QueryOutcome;
import org.pipelineframework.connector.ResolvedConnection;

class StripeConnectorWireTest {
    private static final StripeSecretValue TEST_API_KEY = StripeSecretValue.of("sk_test_51wiretestsecret987654");

    private HttpServer server;
    private URI baseUri;
    private final List<RecordedHttpRequest> requests = new CopyOnWriteArrayList<>();
    private final AtomicReference<Function<RecordedHttpRequest, StubHttpResponse>> handler = new AtomicReference<>();
    private StripeConnectorProvider provider;

    @BeforeEach
    void setUp() throws IOException {
        requests.clear();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handleExchange);
        server.start();
        baseUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        provider = startProvider(baseUri, "acct_test_01", TEST_API_KEY);
    }

    @AfterEach
    void tearDown() {
        if (provider != null) {
            provider.stop(ConnectorRuntimeContext.empty()).toCompletableFuture().join();
        }
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void exercisesAllNineCommandsAndPropagatesIdempotencyKeyAndCorrelationMetadata() {
        handler.set(req -> {
            if ("POST".equals(req.method()) && "/v1/customers".equals(req.path())) {
                return StubHttpResponse.ok("req_cust_1", """
                    {"id":"cus_101","email":"billing@acme.test","name":"Acme","description":"SMB","currency":"usd",
                     "created":1760000001,"livemode":false,"unknown_v2027":"ignored",
                     "metadata":{"org":"acme","tpf_command_id":"cmd-1","tpf_occurrence_id":"occ-1"}}
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/checkout/sessions".equals(req.path())) {
                return StubHttpResponse.ok("req_cs_1", """
                    {"id":"cs_test_101","url":"https://checkout.stripe.com/c/pay/cs_test_101","status":"open",
                     "payment_status":"unpaid","mode":"subscription","customer":"cus_101","amount_total":2900,
                     "currency":"usd","expires_at":1760003600,"livemode":false,"metadata":{"tpf_occurrence_id":"occ-2"}}
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/billing_portal/sessions".equals(req.path())) {
                return StubHttpResponse.ok("req_bps_1", """
                    {"id":"bps_101","url":"https://billing.stripe.com/p/session/bps_101","customer":"cus_101",
                     "return_url":"https://app.example.com/billing","created":1760000002,"livemode":false}
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/subscriptions".equals(req.path())) {
                return StubHttpResponse.ok("req_sub_1", """
                    {"id":"sub_101","customer":"cus_101","status":"active","cancel_at_period_end":false,
                     "current_period_start":1760000000,"current_period_end":1762592000,"latest_invoice":"in_101",
                     "livemode":false,"items":{"data":[{"id":"si_101","price":{"id":"price_starter"},"quantity":2}]},
                     "metadata":{"plan":"starter"}}
                    """);
            }
            if ("DELETE".equals(req.method()) && "/v1/subscriptions/sub_101".equals(req.path())) {
                return StubHttpResponse.ok("req_sub_del", """
                    {"id":"sub_101","customer":"cus_101","status":"canceled","cancel_at_period_end":false,
                     "canceled_at":1760000100,"livemode":false,"items":{"data":[]}}
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/subscriptions/sub_102".equals(req.path())) {
                return StubHttpResponse.ok("req_sub_pe", """
                    {"id":"sub_102","customer":"cus_101","status":"active","cancel_at_period_end":true,
                     "livemode":false,"items":{"data":[]}}
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/billing/meter_events".equals(req.path())) {
                return StubHttpResponse.ok("req_me_1", """
                    {"identifier":"occ-meter-1","event_name":"tpf_finished_items","timestamp":1760000005,
                     "livemode":false,"payload":{"stripe_customer_id":"cus_101","value":"42"}}
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/invoices".equals(req.path())) {
                return StubHttpResponse.ok("req_in_1", """
                    {"id":"in_101","customer":"cus_101","subscription":"sub_101","status":"draft",
                     "amount_due":2900,"amount_paid":0,"amount_remaining":2900,"currency":"usd","created":1760000006,
                     "livemode":false,"metadata":{"period":"2026-12"}}
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/invoices/in_101/finalize".equals(req.path())) {
                return StubHttpResponse.ok("req_in_fin", """
                    {"id":"in_101","customer":"cus_101","subscription":"sub_101","status":"open","number":"INV-0001",
                     "hosted_invoice_url":"https://invoice.stripe.com/i/in_101",
                     "invoice_pdf":"https://pay.stripe.com/invoice/in_101/pdf",
                     "amount_due":2900,"amount_paid":0,"amount_remaining":2900,"currency":"usd","created":1760000006,
                     "livemode":false}
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/refunds".equals(req.path())) {
                return StubHttpResponse.ok("req_re_1", """
                    {"id":"re_101","payment_intent":"pi_101","charge":"ch_101","amount":1500,"currency":"usd",
                     "status":"succeeded","reason":"requested_by_customer","created":1760000010,"livemode":false}
                    """);
            }
            return new StubHttpResponse(404, "req_404", "{\"error\":{\"type\":\"invalid_request_error\"}}");
        });

        // 1. create.customer
        var createCustReq = new StripeCreateCustomerRequest(
            "billing@acme.test", "Acme", "SMB", List.of(new StripeMetadataEntry("org", "acme")));
        var custOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.customer", createCustReq, new CommandDispatchIdentity("cmd-1", "occ-1", "att-1")));
        assertEquals("cus_101", ((StripeCustomer) custOut.output()).customerId());
        RecordedHttpRequest last = requests.get(requests.size() - 1);
        assertEquals("occ-1", last.header("Idempotency-Key"));
        assertEquals("2025-10-29.clover", last.header("Stripe-Version"));
        assertEquals("cmd-1", last.formParams().get("metadata[tpf_command_id]"));
        assertEquals("occ-1", last.formParams().get("metadata[tpf_occurrence_id]"));
        assertNotNull(last.formParams().get("metadata[tpf_request_sha256]"));

        // 2. create.checkout.session (+ optional callback descriptor)
        CommandOperation<StripeCreateCheckoutSessionRequest, StripeOperationConfiguration, StripeCheckoutSession> checkoutOp =
            commandOp("create.checkout.session");
        assertEquals(1, checkoutOp.callbacks().size());
        assertEquals(StripeConnectorProvider.CALLBACK_CHECKOUT_COMPLETED, checkoutOp.callbacks().get(0).id());
        var csOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.checkout.session", new StripeCreateCheckoutSessionRequest(
                "subscription", "cus_101", null, List.of(new StripeLineItem("price_starter", 2)),
                "https://app.example.com/ok", "https://app.example.com/cancel", "org-acme", List.of()),
                new CommandDispatchIdentity("cmd-2", "occ-2", "att-1")));
        assertEquals("cs_test_101", ((StripeCheckoutSession) csOut.output()).sessionId());
        assertEquals("occ-2", requests.get(requests.size() - 1).header("Idempotency-Key"));
        assertEquals("price_starter", requests.get(requests.size() - 1).formParams().get("line_items[0][price]"));

        // 3. create.billing.portal.session (honestly non-reconcilable, idempotent)
        CommandOperation<?, ?, ?> portalOp = commandOp("create.billing.portal.session");
        assertTrue(portalOp.capabilities().providerIdempotencySupported());
        assertFalse(portalOp.capabilities().reconciliationSupported());
        var bpsOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.billing.portal.session", new StripeCreateBillingPortalSessionRequest(
                "cus_101", "https://app.example.com/billing", null),
                new CommandDispatchIdentity("cmd-3", "occ-3", "att-1")));
        assertEquals("bps_101", ((StripeBillingPortalSession) bpsOut.output()).sessionId());

        // 4. create.subscription
        var subOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.subscription", new StripeCreateSubscriptionRequest(
                "cus_101", List.of(new StripeLineItem("price_starter", 2)), "charge_automatically", 0, List.of()),
                new CommandDispatchIdentity("cmd-4", "occ-4", "att-1")));
        StripeSubscription sub = (StripeSubscription) subOut.output();
        assertEquals("sub_101", sub.subscriptionId());
        assertEquals(1, sub.items().size());
        assertEquals("price_starter", sub.items().get(0).priceId());

        // 5a. cancel.subscription immediate (DELETE) & 5b. cancelAtPeriodEnd (POST)
        var cancelImmediate = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("cancel.subscription", new StripeCancelSubscriptionRequest("sub_101", false, true),
                new CommandDispatchIdentity("cmd-5a", "occ-5a", "att-1")));
        assertEquals("canceled", ((StripeSubscription) cancelImmediate.output()).status());
        assertEquals("DELETE", requests.get(requests.size() - 1).method());
        assertEquals("occ-5a", requests.get(requests.size() - 1).header("Idempotency-Key"));

        var cancelPeriodEnd = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("cancel.subscription", new StripeCancelSubscriptionRequest("sub_102", true, false),
                new CommandDispatchIdentity("cmd-5b", "occ-5b", "att-1")));
        assertTrue(((StripeSubscription) cancelPeriodEnd.output()).cancelAtPeriodEnd());
        assertEquals("POST", requests.get(requests.size() - 1).method());

        // 6. record.meter.event (honestly non-reconcilable, deterministic identifier == providerIdempotencyKey)
        CommandOperation<?, ?, ?> meterOp = commandOp("record.meter.event");
        assertTrue(meterOp.capabilities().providerIdempotencySupported());
        assertFalse(meterOp.capabilities().reconciliationSupported());
        var meterOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("record.meter.event", new StripeRecordMeterEventRequest(
                "tpf_finished_items", "cus_101", "42", Instant.ofEpochSecond(1_760_000_005L)),
                new CommandDispatchIdentity("cmd-6", "occ-meter-1", "att-1")));
        assertEquals("occ-meter-1", ((StripeMeterEventReceipt) meterOut.output()).identifier());
        assertEquals("occ-meter-1", requests.get(requests.size() - 1).formParams().get("identifier"));
        assertEquals("occ-meter-1", requests.get(requests.size() - 1).header("Idempotency-Key"));

        // 7. create.invoice
        var invOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.invoice", new StripeCreateInvoiceRequest(
                "cus_101", "sub_101", "send_invoice", 30, "December usage", false, List.of()),
                new CommandDispatchIdentity("cmd-7", "occ-7", "att-1")));
        assertEquals("draft", ((StripeInvoice) invOut.output()).status());

        // 8. finalize.invoice
        var finOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("finalize.invoice", new StripeFinalizeInvoiceRequest("in_101", true),
                new CommandDispatchIdentity("cmd-8", "occ-8", "att-1")));
        StripeInvoice finalized = (StripeInvoice) finOut.output();
        assertEquals("open", finalized.status());
        assertEquals("INV-0001", finalized.number());
        assertEquals("occ-8", requests.get(requests.size() - 1).header("Idempotency-Key"));

        // 9. create.refund
        var refOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.refund", new StripeCreateRefundRequest(
                "pi_101", null, 1500L, "requested_by_customer", List.of()),
                new CommandDispatchIdentity("cmd-9", "occ-9", "att-1")));
        assertEquals("re_101", ((StripeRefund) refOut.output()).refundId());
        assertEquals(1500L, ((StripeRefund) refOut.output()).amountMinor());
    }

    @Test
    void exercisesAllFiveQueriesIncludingPaginationAnd404NotFound() {
        handler.set(req -> {
            if ("/v1/customers/cus_missing".equals(req.path())) {
                return new StubHttpResponse(404, "req_nf", "{\"error\":{\"type\":\"invalid_request_error\"}}");
            }
            if ("/v1/customers/cus_200".equals(req.path())) {
                return StubHttpResponse.ok("req_q1", """
                    {"id":"cus_200","email":"c@acme.test","livemode":false,"created":1760000000,"future_x":123}
                    """);
            }
            if ("/v1/subscriptions/sub_200".equals(req.path())) {
                return StubHttpResponse.ok("req_q2", """
                    {"id":"sub_200","customer":"cus_200","status":"active","cancel_at_period_end":false,
                     "livemode":false,"items":{"data":[{"id":"si_200","price":"price_pro","quantity":1}]}}
                    """);
            }
            if ("/v1/subscriptions".equals(req.path())) {
                return StubHttpResponse.ok("req_q3", """
                    {"has_more":true,"data":[
                      {"id":"sub_200","customer":"cus_200","status":"active","cancel_at_period_end":false,"livemode":false,"items":{"data":[]}},
                      {"id":"sub_201","customer":"cus_200","status":"trialing","cancel_at_period_end":false,"livemode":false,"items":{"data":[]}}
                    ]}
                    """);
            }
            if ("/v1/invoices/in_200".equals(req.path())) {
                return StubHttpResponse.ok("req_q4", """
                    {"id":"in_200","customer":"cus_200","status":"paid","amount_due":5000,"amount_paid":5000,
                     "amount_remaining":0,"currency":"usd","livemode":false}
                    """);
            }
            if ("/v1/invoices".equals(req.path())) {
                return StubHttpResponse.ok("req_q5", """
                    {"has_more":false,"data":[
                      {"id":"in_200","customer":"cus_200","status":"paid","amount_due":5000,"amount_paid":5000,
                       "amount_remaining":0,"currency":"usd","livemode":false}
                    ]}
                    """);
            }
            return new StubHttpResponse(500, "req_err", "{}");
        });

        assertInstanceOf(QueryOutcome.NotFound.class,
            query("get.customer", new StripeCustomerLookup("cus_missing"), StripeCustomer.class));

        var cust = assertInstanceOf(QueryOutcome.Found.class,
            query("get.customer", new StripeCustomerLookup("cus_200"), StripeCustomer.class));
        assertEquals("cus_200", ((StripeCustomer) cust.output()).customerId());

        var sub = assertInstanceOf(QueryOutcome.Found.class,
            query("get.subscription", new StripeSubscriptionLookup("sub_200"), StripeSubscription.class));
        assertEquals("active", ((StripeSubscription) sub.output()).status());

        var subPage = assertInstanceOf(QueryOutcome.Found.class,
            query("list.subscriptions", new StripeListSubscriptionsRequest("cus_200", "all", 2, null),
                StripeSubscriptionPage.class));
        StripeSubscriptionPage page = (StripeSubscriptionPage) subPage.output();
        assertEquals(2, page.subscriptions().size());
        assertTrue(page.hasMore());
        assertEquals("sub_201", page.nextStartingAfter());

        var inv = assertInstanceOf(QueryOutcome.Found.class,
            query("get.invoice", new StripeInvoiceLookup("in_200"), StripeInvoice.class));
        assertEquals(5000L, ((StripeInvoice) inv.output()).amountPaidMinor());

        var invPage = assertInstanceOf(QueryOutcome.Found.class,
            query("list.invoices", new StripeListInvoicesRequest("cus_200", null, "paid", 10, null),
                StripeInvoicePage.class));
        StripeInvoicePage iPage = (StripeInvoicePage) invPage.output();
        assertEquals(1, iPage.invoices().size());
        assertFalse(iPage.hasMore());
    }

    @Test
    void classifiesErrorsWithoutPrivateRetriesAndTreats5xxAndTimeoutsAsAmbiguous() {
        AtomicInteger callCount = new AtomicInteger();
        var req = new StripeCreateCustomerRequest("err@acme.test", "Err", null, List.of());

        Map<Integer, String> expectedTerminal = Map.of(
            401, "stripe-auth-failed",
            403, "stripe-forbidden",
            400, "stripe-invalid-request",
            402, "stripe-card-error",
            409, "stripe-idempotency-conflict");
        for (Map.Entry<Integer, String> entry : expectedTerminal.entrySet()) {
            callCount.set(0);
            handler.set(r -> {
                callCount.incrementAndGet();
                return new StubHttpResponse(entry.getKey(), "req_" + entry.getKey(),
                    "{\"error\":{\"type\":\"invalid_request_error\",\"message\":\"failure\"}}");
            });
            var outcome = assertInstanceOf(CommandOutcome.TerminalFailure.class,
                dispatch("create.customer", req, new CommandDispatchIdentity("cmd-e", "occ-" + entry.getKey(), "att-1")));
            assertEquals(entry.getValue(), outcome.code());
            assertEquals(1, callCount.get(), "Connector must never run private retry loops");
        }

        // 400 with Stripe idempotency_error -> TerminalFailure("stripe-idempotency-conflict")
        callCount.set(0);
        handler.set(r -> {
            callCount.incrementAndGet();
            return new StubHttpResponse(400, "req_400_idemp", "{\"error\":{\"type\":\"idempotency_error\"}}");
        });
        assertEquals("stripe-idempotency-conflict", assertInstanceOf(CommandOutcome.TerminalFailure.class,
            dispatch("create.customer", req, new CommandDispatchIdentity("cmd-i400", "occ-i400", "att-1"))).code());
        assertEquals(1, callCount.get());

        // 409 with Stripe-Should-Retry: true -> Ambiguous("stripe-idempotency-in-progress")
        callCount.set(0);
        handler.set(r -> {
            callCount.incrementAndGet();
            return new StubHttpResponse(409, "req_409_lock", "{\"error\":{\"type\":\"idempotency_error\"}}", "true");
        });
        assertEquals("stripe-idempotency-in-progress", assertInstanceOf(CommandOutcome.Ambiguous.class,
            dispatch("create.customer", req, new CommandDispatchIdentity("cmd-i409", "occ-i409", "att-1"))).code());
        assertEquals(1, callCount.get());

        // Path-traversal / malformed resource ID -> TerminalFailure without network call
        callCount.set(0);
        assertEquals("stripe-invalid-request", assertInstanceOf(QueryOutcome.TerminalFailure.class,
            query("get.customer", new StripeCustomerLookup("cus_123/../admin"), StripeCustomer.class)).code());
        assertEquals(0, callCount.get());

        // 429 -> RetryableFailure (single attempt!)
        callCount.set(0);
        handler.set(r -> {
            callCount.incrementAndGet();
            return new StubHttpResponse(429, "req_429", "{\"error\":{\"type\":\"rate_limit_error\"}}");
        });
        var rateLimited = assertInstanceOf(CommandOutcome.RetryableFailure.class,
            dispatch("create.customer", req, new CommandDispatchIdentity("cmd-429", "occ-429", "att-1")));
        assertEquals("stripe-rate-limited", rateLimited.code());
        assertEquals(1, callCount.get());

        // 503 -> Ambiguous (single attempt!)
        callCount.set(0);
        handler.set(r -> {
            callCount.incrementAndGet();
            return new StubHttpResponse(503, "req_503", "{\"error\":{\"type\":\"api_error\"}}");
        });
        var ambiguous503 = assertInstanceOf(CommandOutcome.Ambiguous.class,
            dispatch("create.customer", req, new CommandDispatchIdentity("cmd-503", "occ-503", "att-1")));
        assertEquals("stripe-upstream-5xx", ambiguous503.code());
        assertEquals(1, callCount.get());

        // Timeout -> Ambiguous (single attempt!)
        callCount.set(0);
        handler.set(r -> {
            callCount.incrementAndGet();
            try {
                Thread.sleep(1500);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return StubHttpResponse.ok("req_late", "{\"id\":\"cus_late\"}");
        });
        CommandOperation<StripeCreateCustomerRequest, StripeOperationConfiguration, StripeCustomer> op =
            commandOp("create.customer");
        var timeoutOutcome = op.dispatch(new CommandInvocation<>(
            req,
            new StripeOperationConfiguration(Optional.of(1)),
            StripeCustomer.class,
            executionContext("create.customer"),
            Optional.of(new CommandDispatchIdentity("cmd-to", "occ-to", "att-1"))))
            .toCompletableFuture()
            .join();
        assertEquals("stripe-transport-timeout", assertInstanceOf(CommandOutcome.Ambiguous.class, timeoutOutcome).code());
        assertEquals(1, callCount.get());
    }

    @Test
    void reconcilesAmbiguousCommandsHonestyChecksMissingMismatchDuplicateTargetDriftAndFinalizeInvoice() {
        var req = new StripeCreateCustomerRequest("rec@acme.test", "Reconcile", null, List.of());
        String expectedSha = StripeWireCodec.canonicalInputSha256(req);
        CommandOperation<StripeCreateCustomerRequest, StripeOperationConfiguration, StripeCustomer> createCust =
            commandOp("create.customer");

        CommandInvocation<StripeCreateCustomerRequest, StripeOperationConfiguration> inv = new CommandInvocation<>(
            req,
            new StripeOperationConfiguration(),
            StripeCustomer.class,
            executionContext("create.customer"),
            Optional.of(new CommandDispatchIdentity("cmd-rec-1", "occ-rec-1", "att-1")));
        CommandRecoveryTarget target = createCust.recoveryTarget(inv).orElseThrow();
        assertFalse(target.identity().contains("sk_test_"));

        CommandRecoveryBinding binding = recoveryBinding("create.customer", StripeCreateCustomerRequest.class,
            StripeCustomer.class, "cmd-rec-1", "occ-rec-1", "att-1", expectedSha, target);

        // 1. Not found yet -> Unresolved("not-found-yet")
        handler.set(r -> StubHttpResponse.ok("req_s1", "{\"data\":[]}"));
        var notFound = createCust.reconcile(new CommandReconciliationInvocation<>(inv, binding))
            .toCompletableFuture().join();
        assertEquals("not-found-yet", assertInstanceOf(CommandReconciliationResult.Unresolved.class, notFound).code());

        // 2. Wrong digest -> never promote to success!
        handler.set(r -> StubHttpResponse.ok("req_s2", """
            {"data":[{"id":"cus_wrong","email":"rec@acme.test","livemode":false,
              "metadata":{"tpf_command_id":"cmd-rec-1","tpf_occurrence_id":"occ-rec-1","tpf_request_sha256":"0000"}}]}
            """));
        var wrongDigest = createCust.reconcile(new CommandReconciliationInvocation<>(inv, binding))
            .toCompletableFuture().join();
        assertEquals("not-found-yet", assertInstanceOf(CommandReconciliationResult.Unresolved.class, wrongDigest).code());

        // 3. Multiple matches -> Unresolved("ambiguous-multiple-matches")
        handler.set(r -> StubHttpResponse.ok("req_s3", """
            {"data":[
              {"id":"cus_a","livemode":false,"metadata":{"tpf_command_id":"cmd-rec-1","tpf_occurrence_id":"occ-rec-1","tpf_request_sha256":"%s"}},
              {"id":"cus_b","livemode":false,"metadata":{"tpf_command_id":"cmd-rec-1","tpf_occurrence_id":"occ-rec-1","tpf_request_sha256":"%s"}}
            ]}
            """.formatted(expectedSha, expectedSha)));
        var duplicate = createCust.reconcile(new CommandReconciliationInvocation<>(inv, binding))
            .toCompletableFuture().join();
        assertEquals("ambiguous-multiple-matches",
            assertInstanceOf(CommandReconciliationResult.Unresolved.class, duplicate).code());

        // 4. Exact single match -> ConfirmedSucceeded with RECONCILIATION receipt
        handler.set(r -> StubHttpResponse.ok("req_s4", """
            {"data":[{"id":"cus_confirmed","email":"rec@acme.test","livemode":false,
              "metadata":{"tpf_command_id":"cmd-rec-1","tpf_occurrence_id":"occ-rec-1","tpf_request_sha256":"%s"}}]}
            """.formatted(expectedSha)));
        var confirmed = assertInstanceOf(CommandReconciliationResult.ConfirmedSucceeded.class,
            createCust.reconcile(new CommandReconciliationInvocation<>(inv, binding)).toCompletableFuture().join());
        assertEquals("cus_confirmed", ((StripeCustomer) confirmed.outcome().output()).customerId());
        assertEquals(CommandMachineConfirmation.READ_AFTER_WRITE_VERIFIED,
            confirmed.outcome().confirmation().machineConfirmation());
        assertEquals(CommandReferencePurpose.RECONCILIATION, confirmed.receipt().purpose());

        // 5. Target drift -> Unresolved("target-mismatch")
        StripeConnectorProvider retargeted = startProvider(baseUri, "acct_different_99", TEST_API_KEY);
        try {
            @SuppressWarnings("unchecked")
            CommandOperation<StripeCreateCustomerRequest, StripeOperationConfiguration, StripeCustomer> otherOp =
                (CommandOperation<StripeCreateCustomerRequest, StripeOperationConfiguration, StripeCustomer>)
                    retargeted.operations().stream().filter(o -> o.id().equals("create.customer")).findFirst().orElseThrow();
            var drifted = otherOp.reconcile(new CommandReconciliationInvocation<>(inv, binding))
                .toCompletableFuture().join();
            assertEquals("target-mismatch", assertInstanceOf(CommandReconciliationResult.Unresolved.class, drifted).code());
        } finally {
            retargeted.stop(ConnectorRuntimeContext.empty()).toCompletableFuture().join();
        }

        // 6. finalize.invoice reconciliation: draft -> Unresolved; open -> ConfirmedSucceeded
        var finReq = new StripeFinalizeInvoiceRequest("in_rec_1", true);
        CommandOperation<StripeFinalizeInvoiceRequest, StripeOperationConfiguration, StripeInvoice> finOp =
            commandOp("finalize.invoice");
        CommandInvocation<StripeFinalizeInvoiceRequest, StripeOperationConfiguration> finInv = new CommandInvocation<>(
            finReq, new StripeOperationConfiguration(), StripeInvoice.class, executionContext("finalize.invoice"),
            Optional.of(new CommandDispatchIdentity("cmd-fin-1", "occ-fin-1", "att-1")));
        CommandRecoveryBinding finBinding = recoveryBinding("finalize.invoice", StripeFinalizeInvoiceRequest.class,
            StripeInvoice.class, "cmd-fin-1", "occ-fin-1", "att-1",
            StripeWireCodec.canonicalInputSha256(finReq), finOp.recoveryTarget(finInv).orElseThrow());

        handler.set(r -> StubHttpResponse.ok("req_f1", "{\"id\":\"in_rec_1\",\"status\":\"draft\",\"auto_advance\":true,\"livemode\":false}"));
        assertEquals("invoice-still-draft", assertInstanceOf(CommandReconciliationResult.Unresolved.class,
            finOp.reconcile(new CommandReconciliationInvocation<>(finInv, finBinding)).toCompletableFuture().join()).code());

        handler.set(r -> StubHttpResponse.ok("req_f1b", "{\"id\":\"in_rec_1\",\"status\":\"open\",\"auto_advance\":false,\"livemode\":false}"));
        assertEquals("invoice-auto-advance-mismatch", assertInstanceOf(CommandReconciliationResult.Unresolved.class,
            finOp.reconcile(new CommandReconciliationInvocation<>(finInv, finBinding)).toCompletableFuture().join()).code());

        handler.set(r -> StubHttpResponse.ok("req_f2", "{\"id\":\"in_rec_1\",\"status\":\"open\",\"auto_advance\":true,\"livemode\":false}"));
        var finConfirmed = assertInstanceOf(CommandReconciliationResult.ConfirmedSucceeded.class,
            finOp.reconcile(new CommandReconciliationInvocation<>(finInv, finBinding)).toCompletableFuture().join());
        assertEquals("open", ((StripeInvoice) finConfirmed.outcome().output()).status());

        // 7. Incomplete page (has_more=true) must NOT confirm uniqueness
        handler.set(r -> StubHttpResponse.ok("req_s5", """
            {"has_more":true,"data":[{"id":"cus_page1","email":"rec@acme.test","livemode":false,
              "metadata":{"tpf_command_id":"cmd-rec-1","tpf_occurrence_id":"occ-rec-1","tpf_request_sha256":"%s"}}]}
            """.formatted(expectedSha)));
        assertEquals("inquiry-incomplete-page", assertInstanceOf(CommandReconciliationResult.Unresolved.class,
            createCust.reconcile(new CommandReconciliationInvocation<>(inv, binding)).toCompletableFuture().join()).code());

        // 8. cancel.subscription scheduled reconciliation requires matching occurrence metadata
        var cancelReq = new StripeCancelSubscriptionRequest("sub_sched_1", true, false);
        String cancelSha = StripeWireCodec.canonicalInputSha256(cancelReq);
        CommandOperation<StripeCancelSubscriptionRequest, StripeOperationConfiguration, StripeSubscription> cancelOp =
            commandOp("cancel.subscription");
        assertFalse(cancelOp.capabilities().providerIdempotencySupported());
        CommandInvocation<StripeCancelSubscriptionRequest, StripeOperationConfiguration> cancelInv =
            new CommandInvocation<>(cancelReq, new StripeOperationConfiguration(), StripeSubscription.class,
                executionContext("cancel.subscription"),
                Optional.of(new CommandDispatchIdentity("cmd-can-1", "occ-can-1", "att-1")));
        CommandRecoveryBinding cancelBinding = recoveryBinding("cancel.subscription",
            StripeCancelSubscriptionRequest.class, StripeSubscription.class, "cmd-can-1", "occ-can-1", "att-1",
            cancelSha, cancelOp.recoveryTarget(cancelInv).orElseThrow());

        // Without matching occurrence metadata -> Unresolved even if cancel_at_period_end is true
        handler.set(r -> StubHttpResponse.ok("req_can1", """
            {"id":"sub_sched_1","status":"active","cancel_at_period_end":true,"livemode":false,"items":{"data":[]}}
            """));
        assertEquals("subscription-not-canceled", assertInstanceOf(CommandReconciliationResult.Unresolved.class,
            cancelOp.reconcile(new CommandReconciliationInvocation<>(cancelInv, cancelBinding)).toCompletableFuture().join()).code());

        // With matching occurrence metadata -> ConfirmedSucceeded
        handler.set(r -> StubHttpResponse.ok("req_can2", """
            {"id":"sub_sched_1","status":"active","cancel_at_period_end":true,"livemode":false,"items":{"data":[]},
             "metadata":{"tpf_command_id":"cmd-can-1","tpf_occurrence_id":"occ-can-1","tpf_request_sha256":"%s"}}
            """.formatted(cancelSha)));
        var cancelConfirmed = assertInstanceOf(CommandReconciliationResult.ConfirmedSucceeded.class,
            cancelOp.reconcile(new CommandReconciliationInvocation<>(cancelInv, cancelBinding)).toCompletableFuture().join());
        assertEquals("sub_sched_1", ((StripeSubscription) cancelConfirmed.outcome().output()).subscriptionId());
    }

    @Test
    void handlesPostWriteDecodeFailureMultilineDescriptionsMetadataLimitsAndMalformedPages() {
        // Post-write 2xx decode failure -> Ambiguous (never TerminalFailure invalid-request)
        handler.set(r -> StubHttpResponse.ok("req_bad2xx", """
            {"id":"sub_bad","status":"canceled","livemode":false,"items":{"data":[{"id":"si_1","quantity":-5}]}}
            """));
        var decodeFail = assertInstanceOf(CommandOutcome.Ambiguous.class,
            dispatch("cancel.subscription", new StripeCancelSubscriptionRequest("sub_bad", false, false),
                new CommandDispatchIdentity("cmd-dec", "occ-dec", "att-1")));
        assertEquals("stripe-response-decode-failed", decodeFail.code());
        assertFalse(decodeFail.references().isEmpty());

        // Multiline descriptions + remote metadata key with internal newline do not break customer reads
        handler.set(r -> StubHttpResponse.ok("req_ml", """
            {"id":"cus_ml","description":"Line 1\\nLine 2","livemode":false,
             "metadata":{"good_key":"ok","remote\\nkey":"ignored","tpf_resume_token":"never"}}
            """));
        var mlCust = (StripeCustomer) assertInstanceOf(QueryOutcome.Found.class,
            query("get.customer", new StripeCustomerLookup("cus_ml"), StripeCustomer.class)).output();
        assertEquals("Line 1\nLine 2", mlCust.description());
        assertEquals(List.of(new StripeMetadataEntry("good_key", "ok")), mlCust.metadata());

        // Basil+ item-level periods preserved without overwriting subscription-level periods
        handler.set(r -> StubHttpResponse.ok("req_basil", """
            {"id":"sub_basil","status":"active","livemode":false,
             "items":{"data":[
               {"id":"si_m","price":"price_m","quantity":1,"current_period_start":1760000000,"current_period_end":1762592000},
               {"id":"si_q","price":"price_q","quantity":1,"current_period_start":1760000000,"current_period_end":1767776000}
             ]}}
            """));
        var basilSub = (StripeSubscription) assertInstanceOf(QueryOutcome.Found.class,
            query("get.subscription", new StripeSubscriptionLookup("sub_basil"), StripeSubscription.class)).output();
        assertEquals(null, basilSub.currentPeriodStart());
        assertEquals(Instant.ofEpochSecond(1762592000L), basilSub.items().get(0).currentPeriodEnd());
        assertEquals(Instant.ofEpochSecond(1767776000L), basilSub.items().get(1).currentPeriodEnd());

        // Malformed list response ({} or has_more=true with empty data) must NOT return Found
        handler.set(r -> StubHttpResponse.ok("req_empty_obj", "{}"));
        assertInstanceOf(QueryOutcome.TemporarilyUnavailable.class,
            query("list.invoices", new StripeListInvoicesRequest(null, null, null, 10, null), StripeInvoicePage.class));
        handler.set(r -> StubHttpResponse.ok("req_bad_more", "{\"data\":[],\"has_more\":true}"));
        assertInstanceOf(QueryOutcome.TemporarilyUnavailable.class,
            query("list.subscriptions", new StripeListSubscriptionsRequest(null, null, 10, null),
                StripeSubscriptionPage.class));

        // Checkout setup mode requires currency and transmits it
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
            () -> new StripeCreateCheckoutSessionRequest(
                "setup", "cus_1", null, List.of(), null, "https://app.example/ok", null, null, List.of()));
        handler.set(r -> StubHttpResponse.ok("req_setup", """
            {"id":"cs_setup_1","mode":"setup","status":"open","currency":"usd","livemode":false}
            """));
        var setupOut = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.checkout.session", new StripeCreateCheckoutSessionRequest(
                "setup", "cus_1", null, List.of(), "usd", "https://app.example/ok", null, null, List.of()),
                new CommandDispatchIdentity("cmd-setup", "occ-setup", "att-1")));
        assertEquals("cs_setup_1", ((StripeCheckoutSession) setupOut.output()).sessionId());
        assertEquals("usd", requests.get(requests.size() - 1).formParams().get("currency"));

        // Outbound metadata > 47 user keys (+3 correlation keys = 51 > 50 Stripe limit) fails pre-send
        List<StripeMetadataEntry> tooMany = new java.util.ArrayList<>();
        for (int i = 0; i < 48; i++) {
            tooMany.add(new StripeMetadataEntry("k" + i, "v" + i));
        }
        var metaLimitFail = assertInstanceOf(CommandOutcome.TerminalFailure.class,
            dispatch("create.customer", new StripeCreateCustomerRequest("m@acme.test", null, null, tooMany),
                new CommandDispatchIdentity("cmd-meta", "occ-meta", "att-1")));
        assertEquals("stripe-invalid-request", metaLimitFail.code());

        // Explicit host baseUri must NOT be overwritten when provider fills a missing default accountId
        StripeConnectorProvider hostUriProvider = new StripeConnectorProvider();
        HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
        ConnectionResolver hostResolver = new ConnectionResolver() {
            @Override
            @SuppressWarnings("unchecked")
            public <C extends ResolvedConnection> CompletionStage<C> resolve(ConnectionResolutionRequest<C> request) {
                return CompletableFuture.completedFuture((C) AuthenticatedStripeConnection.of(
                    client, TEST_API_KEY, Optional.empty(), baseUri, Optional.empty(), Optional.empty()));
            }
        };
        ConnectorRuntimeContext hostCtx = ConnectorRuntimeContext.of(
            "host-uri-test", Runnable::run, Clock.systemUTC(), Optional.of(hostResolver));
        hostUriProvider.start(hostCtx, new StripeProviderConfiguration(
            new ConnectionRef("billing"),
            Optional.of("https://wrong-override.invalid"),
            Optional.empty(),
            Optional.of("acct_fallback"),
            Optional.empty())).toCompletableFuture().join();
        try {
            handler.set(r -> StubHttpResponse.ok("req_host_ok", "{\"id\":\"cus_host\",\"livemode\":false}"));
            @SuppressWarnings("unchecked")
            QueryOperation<StripeCustomerLookup, StripeOperationConfiguration, StripeCustomer> getCust =
                (QueryOperation<StripeCustomerLookup, StripeOperationConfiguration, StripeCustomer>)
                    hostUriProvider.operations().stream().filter(o -> o.id().equals("get.customer")).findFirst().orElseThrow();
            var hostOut = assertInstanceOf(QueryOutcome.Found.class,
                getCust.query(new QueryInvocation<>(
                    new StripeCustomerLookup("cus_host"), new StripeOperationConfiguration(),
                    StripeCustomer.class, ConnectorExecutionContext.empty())).toCompletableFuture().join());
            assertEquals("cus_host", ((StripeCustomer) hostOut.output()).customerId());
        } finally {
            hostUriProvider.stop(ConnectorRuntimeContext.empty()).toCompletableFuture().join();
        }
    }

    private StripeConnectorProvider startProvider(URI uri, String accountId, StripeSecretValue apiKey) {
        StripeConnectorProvider p = new StripeConnectorProvider();
        HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
        ConnectionResolver resolver = new ConnectionResolver() {
            @Override
            @SuppressWarnings("unchecked")
            public <C extends ResolvedConnection> CompletionStage<C> resolve(ConnectionResolutionRequest<C> request) {
                return CompletableFuture.completedFuture((C) AuthenticatedStripeConnection.of(
                    client, apiKey, Optional.empty(), uri, Optional.of("2025-10-29.clover"), Optional.of(accountId)));
            }
        };
        ConnectorRuntimeContext runtimeCtx = ConnectorRuntimeContext.of(
            "wire-test", Runnable::run, Clock.systemUTC(), Optional.of(resolver));
        p.start(runtimeCtx, new StripeProviderConfiguration(
            new ConnectionRef("billing"), Optional.empty(), Optional.empty(), Optional.of(accountId), Optional.empty()))
            .toCompletableFuture()
            .join();
        return p;
    }

    @Test
    void supportsInlinePriceDataAndStripeTaxFieldsAndDecodesNetOfTaxAmounts() {
        handler.set(req -> {
            if ("POST".equals(req.method()) && "/v1/checkout/sessions".equals(req.path())) {
                return StubHttpResponse.ok("req_tax_chk", """
                    {
                      "id": "cs_tax_1",
                      "url": "https://checkout.stripe.com/c/pay/cs_tax_1",
                      "status": "open",
                      "payment_status": "unpaid",
                      "mode": "subscription",
                      "customer": "cus_tax_1",
                      "amount_subtotal": 4900,
                      "amount_total": 5929,
                      "total_details": {"amount_tax": 1029},
                      "currency": "eur",
                      "expires_at": 1760003600,
                      "livemode": false
                    }
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/subscriptions".equals(req.path())) {
                return StubHttpResponse.ok("req_tax_sub", """
                    {
                      "id": "sub_tax_1",
                      "customer": "cus_tax_1",
                      "status": "active",
                      "cancel_at_period_end": false,
                      "livemode": false,
                      "items": {"data": []}
                    }
                    """);
            }
            if ("POST".equals(req.method()) && "/v1/invoices".equals(req.path())) {
                // Stripe Basil (2025+) format with subtotal_excluding_tax + total_taxes[] instead of top-level tax
                return StubHttpResponse.ok("req_tax_inv", """
                    {
                      "id": "in_tax_1",
                      "customer": "cus_tax_1",
                      "status": "draft",
                      "amount_due": 5929,
                      "amount_paid": 0,
                      "amount_remaining": 5929,
                      "subtotal": 4900,
                      "subtotal_excluding_tax": 4900,
                      "total_taxes": [{"amount": 1029}],
                      "currency": "eur",
                      "livemode": false
                    }
                    """);
            }
            return new StubHttpResponse(500, "req_err", "{}");
        });

        var priceData = new StripePriceData(
            "EUR", 4900L, "Starter Server-Equivalent Capacity", "month", "exclusive", "txcd_10103001");
        var checkoutReq = new StripeCreateCheckoutSessionRequest(
            "subscription",
            "cus_tax_1",
            null,
            List.of(StripeLineItem.ofPriceData(priceData, 1L)),
            "eur",
            "https://billing.mokapot.dev/success",
            "https://billing.mokapot.dev/cancel",
            "org_eu_1",
            List.of(new StripeMetadataEntry("planCode", "starter")),
            true,
            true,
            "auto",
            "auto");
        var chkOutcome = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.checkout.session", checkoutReq, new CommandDispatchIdentity("cmd-tx1", "occ-tx1", "att-1")));
        StripeCheckoutSession session = (StripeCheckoutSession) chkOutcome.output();
        assertEquals("cs_tax_1", session.sessionId());
        assertEquals(5929L, session.amountTotalMinor());
        assertEquals(4900L, session.amountSubtotalMinor());
        assertEquals(1029L, session.amountTaxMinor());

        RecordedHttpRequest chkHttp = requests.get(0);
        assertEquals("eur", chkHttp.formParams().get("line_items[0][price_data][currency]"));
        assertEquals("4900", chkHttp.formParams().get("line_items[0][price_data][unit_amount]"));
        assertEquals("Starter Server-Equivalent Capacity", chkHttp.formParams().get("line_items[0][price_data][product_data][name]"));
        assertEquals("txcd_10103001", chkHttp.formParams().get("line_items[0][price_data][product_data][tax_code]"));
        assertEquals("month", chkHttp.formParams().get("line_items[0][price_data][recurring][interval]"));
        assertEquals("exclusive", chkHttp.formParams().get("line_items[0][price_data][tax_behavior]"));
        assertEquals("1", chkHttp.formParams().get("line_items[0][quantity]"));
        assertEquals("true", chkHttp.formParams().get("automatic_tax[enabled]"));
        assertEquals("true", chkHttp.formParams().get("tax_id_collection[enabled]"));
        assertEquals("auto", chkHttp.formParams().get("customer_update[address]"));
        assertEquals("auto", chkHttp.formParams().get("customer_update[name]"));

        var subReq = new StripeCreateSubscriptionRequest(
            "cus_tax_1",
            List.of(new StripeLineItem("price_starter_eur", 1L)),
            "charge_automatically",
            0,
            List.of(),
            true);
        assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.subscription", subReq, new CommandDispatchIdentity("cmd-tx2", "occ-tx2", "att-1")));
        assertEquals("true", requests.get(1).formParams().get("automatic_tax[enabled]"));

        var invReq = new StripeCreateInvoiceRequest(
            "cus_tax_1", null, "send_invoice", 30, "Enterprise Net-30", true, List.of(), true);
        var invOutcome = assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.invoice", invReq, new CommandDispatchIdentity("cmd-tx3", "occ-tx3", "att-1")));
        StripeInvoice inv = (StripeInvoice) invOutcome.output();
        assertEquals(4900L, inv.subtotalMinor());
        assertEquals(1029L, inv.taxMinor());
        assertEquals("true", requests.get(2).formParams().get("automatic_tax[enabled]"));

        // Mixed subscription basket: recurring monthly plan + one-time inline setup fee is valid in Stripe
        var setupFee = new StripePriceData("EUR", 1500L, "Onboarding Setup Fee", null, "exclusive", "txcd_10103001");
        var mixedBasketReq = new StripeCreateCheckoutSessionRequest(
            "subscription",
            "cus_tax_1",
            null,
            List.of(StripeLineItem.ofPriceData(priceData, 1L), StripeLineItem.ofPriceData(setupFee, 1L)),
            "eur",
            "https://billing.mokapot.dev/success",
            "https://billing.mokapot.dev/cancel",
            "org_eu_1",
            List.of(),
            true,
            false,
            "auto",
            null);
        assertInstanceOf(CommandOutcome.Succeeded.class,
            dispatch("create.checkout.session", mixedBasketReq, new CommandDispatchIdentity("cmd-mix", "occ-mix", "att-1")));
        RecordedHttpRequest mixHttp = requests.get(requests.size() - 1);
        assertEquals("month", mixHttp.formParams().get("line_items[0][price_data][recurring][interval]"));
        assertEquals("1500", mixHttp.formParams().get("line_items[1][price_data][unit_amount]"));
        assertFalse(mixHttp.formParams().containsKey("line_items[1][price_data][recurring][interval]"));

        // Inclusive-tax invoice without subtotal_excluding_tax still yields pre-tax subtotalMinor
        StripeInvoice inclusiveClassic = StripeWireCodec.decodeInvoice(StripeWireCodec.readJson("""
            {"id":"in_inc_1","customer":"cus_tax_1","status":"paid","amount_due":1200,"amount_paid":1200,
             "amount_remaining":0,"subtotal":1200,"tax":200,
             "total_tax_amounts":[{"amount":200,"inclusive":true}],"currency":"eur","livemode":false}
            """));
        assertEquals(1000L, inclusiveClassic.subtotalMinor());
        assertEquals(200L, inclusiveClassic.taxMinor());

        StripeInvoice inclusiveBasil = StripeWireCodec.decodeInvoice(StripeWireCodec.readJson("""
            {"id":"in_inc_2","customer":"cus_tax_1","status":"paid","amount_due":1200,"amount_paid":1200,
             "amount_remaining":0,"subtotal":1200,
             "total_taxes":[{"amount":200,"tax_behavior":"inclusive"}],"currency":"eur","livemode":false}
            """));
        assertEquals(1000L, inclusiveBasil.subtotalMinor());
        assertEquals(200L, inclusiveBasil.taxMinor());

        // Validation guards
        assertThrows(IllegalArgumentException.class, () -> new StripeLineItem("price_1", 1L, priceData));
        assertThrows(IllegalArgumentException.class, () -> new StripeLineItem(null, 1L, null));
        assertThrows(IllegalArgumentException.class, () -> new StripeCreateSubscriptionRequest(
            "cus_tax_1", List.of(StripeLineItem.ofPriceData(priceData, 1L)), null, 0, List.of(), false));
        assertThrows(IllegalArgumentException.class, () -> new StripeCreateCheckoutSessionRequest(
            "subscription", null, null, List.of(new StripeLineItem("price_1", 1L)), "eur",
            "https://app.test/ok", null, null, List.of(), true, false, "auto", null));
        assertThrows(IllegalArgumentException.class, () -> new StripeCreateCheckoutSessionRequest(
            "subscription", "cus_1", null,
            List.of(StripeLineItem.ofPriceData(new StripePriceData("eur", 1000L, "One-time", null), 1L)),
            "eur", "https://app.test/ok", null, null, List.of(), false, false, null, null));
        assertThrows(IllegalArgumentException.class, () -> new StripePriceData("eur", -1L, "Neg", "month"));
        assertThrows(IllegalArgumentException.class, () -> new StripePriceData("eur", 100L, "Bad", "decade"));
        assertThrows(IllegalArgumentException.class, () -> new StripePriceData("eur", 100L, "Bad", "month", "bogus", null));
    }

    @SuppressWarnings("unchecked")
    private <I, O> CommandOperation<I, StripeOperationConfiguration, O> commandOp(String id) {
        return (CommandOperation<I, StripeOperationConfiguration, O>) provider.operations().stream()
            .filter(op -> op instanceof CommandOperation<?, ?, ?> && op.id().equals(id))
            .findFirst()
            .orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private <I, O> QueryOperation<I, StripeOperationConfiguration, O> queryOp(String id) {
        return (QueryOperation<I, StripeOperationConfiguration, O>) provider.operations().stream()
            .filter(op -> op instanceof QueryOperation<?, ?, ?> && op.id().equals(id))
            .findFirst()
            .orElseThrow();
    }

    private <I, O> CommandOutcome<O> dispatch(String opId, I input, CommandDispatchIdentity identity) {
        CommandOperation<I, StripeOperationConfiguration, O> op = commandOp(opId);
        return op.dispatch(new CommandInvocation<>(
            input, new StripeOperationConfiguration(), Object.class, executionContext(opId), Optional.of(identity)))
            .toCompletableFuture()
            .join();
    }

    private <I, O> QueryOutcome<O> query(String opId, I input, Class<O> outputType) {
        QueryOperation<I, StripeOperationConfiguration, O> op = queryOp(opId);
        return op.query(new QueryInvocation<>(
            input, new StripeOperationConfiguration(), outputType, ConnectorExecutionContext.empty()))
            .toCompletableFuture()
            .join();
    }

    private static ConnectorExecutionContext executionContext(String opId) {
        var opIdentity = new ConnectorOperationIdentity(
            StripeConnectorProvider.PROVIDER_ID, opId, ConnectorOperationKind.COMMAND, 1);
        return new ConnectorExecutionContext(
            Optional.of("tenant-acme"),
            Optional.of("exec-1"),
            Optional.of("pipe-billing"),
            Optional.of("v1"),
            Optional.of("1.0.0"),
            Optional.of("step-" + opId),
            Optional.of(new ConnectorInvocationTarget(ConnectorBindingName.of("billing-stripe"), opIdentity)),
            Optional.empty(),
            Optional.empty(),
            Optional.empty());
    }

    private static CommandRecoveryBinding recoveryBinding(
        String opId, Class<?> inputType, Class<?> outputType,
        String commandId, String occurrenceId, String attemptId, String inputDigest,
        CommandRecoveryTarget target
    ) {
        var opSchema = ConnectorConfigSchema.record(StripeOperationConfiguration.class, "stripe.api.operation", 1);
        var opSnapshot = ConnectorConfigurationSnapshot.from(opSchema, ConnectorConfigurationDocument.empty(), false);
        var opIdentity = new ConnectorOperationIdentity(
            StripeConnectorProvider.PROVIDER_ID, opId, ConnectorOperationKind.COMMAND, 1);
        return new CommandRecoveryBinding(
            "tenant-acme", commandId, occurrenceId, attemptId, "exec-1", "pipe-billing", "v1", "1.0.0",
            "step-" + opId, opIdentity, 1, ConnectorBindingName.of("billing-stripe"),
            inputType.getName(), outputType.getName(), inputDigest, opSnapshot, target);
    }

    private void handleExchange(HttpExchange exchange) throws IOException {
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        Map<String, String> headers = new LinkedHashMap<>();
        exchange.getRequestHeaders().forEach((k, v) -> {
            if (!v.isEmpty()) headers.put(k, v.get(0));
        });
        RecordedHttpRequest recorded = new RecordedHttpRequest(
            exchange.getRequestMethod(),
            exchange.getRequestURI().getPath(),
            exchange.getRequestURI().getRawQuery(),
            headers,
            body,
            parseForm(body));
        requests.add(recorded);
        StubHttpResponse response = handler.get().apply(recorded);
        if (response.requestId() != null) {
            exchange.getResponseHeaders().add("Request-Id", response.requestId());
        }
        if (response.shouldRetry() != null) {
            exchange.getResponseHeaders().add("Stripe-Should-Retry", response.shouldRetry());
        }
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        byte[] bytes = response.body().getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(response.status(), bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static Map<String, String> parseForm(String raw) {
        Map<String, String> map = new LinkedHashMap<>();
        if (raw == null || raw.isBlank()) {
            return map;
        }
        for (String pair : raw.split("&")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                map.put(k, v);
            }
        }
        return map;
    }

    private record RecordedHttpRequest(
        String method,
        String path,
        String rawQuery,
        Map<String, String> headers,
        String rawBody,
        Map<String, String> formParams
    ) {
        String header(String name) {
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                if (entry.getKey().equalsIgnoreCase(name)) {
                    return entry.getValue();
                }
            }
            return null;
        }
    }

    private record StubHttpResponse(int status, String requestId, String body, String shouldRetry) {
        StubHttpResponse(int status, String requestId, String body) {
            this(status, requestId, body, null);
        }

        static StubHttpResponse ok(String requestId, String body) {
            return new StubHttpResponse(200, requestId, body, null);
        }
    }

    @Test
    void rejectsNonLoopbackHttpPreservesLongHostPathIdentityAndBoundsResponseBytes() {
        HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build();
        assertThrows(IllegalArgumentException.class, () -> AuthenticatedStripeConnection.of(
            client, TEST_API_KEY, Optional.empty(), URI.create("http://api.stripe.com"), Optional.empty(), Optional.empty()));

        String longHost = "a".repeat(120) + ".gateway.example.test";
        AuthenticatedStripeConnection pathA = AuthenticatedStripeConnection.of(
            client, TEST_API_KEY, Optional.empty(), URI.create("https://" + longHost + "/v1/tenant-a"),
            Optional.empty(), Optional.of("acct_test_01"));
        AuthenticatedStripeConnection pathB = AuthenticatedStripeConnection.of(
            client, TEST_API_KEY, Optional.empty(), URI.create("https://" + longHost + "/v1/tenant-b"),
            Optional.empty(), Optional.of("acct_test_01"));
        String idA = pathA.recoveryDestinationIdentity(new ConnectionRef("stripe.primary"), Optional.empty());
        String idB = pathB.recoveryDestinationIdentity(new ConnectionRef("stripe.primary"), Optional.empty());
        assertTrue(idA.length() <= 128 && idB.length() <= 128);
        assertFalse(idA.equals(idB));

        handler.set(r -> StubHttpResponse.ok("req_big", "{\"data\":\"" + "x".repeat(256) + "\"}"));
        AuthenticatedStripeConnection conn = AuthenticatedStripeConnection.of(
            client, TEST_API_KEY, Optional.empty(), baseUri, Optional.empty(), Optional.of("acct_test_01"));
        java.net.http.HttpRequest req = java.net.http.HttpRequest.newBuilder(URI.create(baseUri + "/v1/customers"))
            .GET().build();
        assertThrows(java.util.concurrent.CompletionException.class, () ->
            StripeWireClient.send(conn, req, java.time.Duration.ofSeconds(5), 32).toCompletableFuture().join());
    }
}
