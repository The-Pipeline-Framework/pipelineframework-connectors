package org.pipelineframework.connector.stripe;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.pipelineframework.connector.CommandDispatchIdentity;
import org.pipelineframework.connector.CommandInvocation;
import org.pipelineframework.connector.CommandOperation;
import org.pipelineframework.connector.CommandOutcome;
import org.pipelineframework.connector.CommandPolicy;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorBindingDefinition;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorBindingRegistry;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.connector.QueryInvocation;
import org.pipelineframework.connector.QueryOperation;
import org.pipelineframework.connector.QueryOutcome;
import org.pipelineframework.connector.ResolvedConnection;

/**
 * Opt-in live Stripe Sandbox wire qualification test (Core Lead Gap 2).
 *
 * <p>Skipped automatically unless {@code STRIPE_SANDBOX_SECRET_KEY} is set in the shell to a
 * test-mode key ({@code sk_test_...}). Fails closed on live keys ({@code sk_live_...}) and never
 * touches production accounts.
 *
 * <p>Optional environment variables:
 * <ul>
 *   <li>{@code STRIPE_SANDBOX_TAX_ENABLED=true} — also tests {@code automatic_tax[enabled]=true}
 *       once Stripe Tax origin address is configured in the Sandbox.</li>
 *   <li>{@code STRIPE_SANDBOX_METER_EVENT_NAME=<event_name>} — also qualifies
 *       {@code record.meter.event@1} against a Billing Meter configured in the Sandbox.</li>
 * </ul>
 */
@EnabledIfEnvironmentVariable(named = "STRIPE_SANDBOX_SECRET_KEY", matches = "^sk_test_.+")
class StripeLiveSandboxQualificationTest {

    @Test
    @SuppressWarnings("unchecked")
    void qualifiesCommandsAndQueriesAgainstRealStripeSandbox() {
        String rawKey = System.getenv("STRIPE_SANDBOX_SECRET_KEY");
        StripeSecretValue secretKey = StripeSecretValue.of(rawKey);
        assertEquals("test", secretKey.keyMode(), "Live qualification MUST only run with a sk_test_... Sandbox key");

        boolean taxEnabled = "true".equalsIgnoreCase(System.getenv("STRIPE_SANDBOX_TAX_ENABLED"));
        String meterEventName = System.getenv("STRIPE_SANDBOX_METER_EVENT_NAME");
        String runTag = "tpf-qual-" + UUID.randomUUID().toString().substring(0, 8);

        ConnectorBindingName bindingName = ConnectorBindingName.of("sandbox-stripe");
        ConnectorBindingDefinition bindingDef = new ConnectorBindingDefinition(
            bindingName,
            StripeConnectorProvider.PROVIDER_ID,
            1,
            new ConnectorConfigurationDocument(Map.of("connection", "sandbox")));
        ConnectorBindingRegistry bindings = ConnectorBindingRegistry.fromProviders(
            List.of(bindingDef), List.of(new StripeConnectorProvider()));

        HttpClient httpClient = StripeConfigConnectionResolver.defaultHttpClient();
        ConnectionResolver resolver = new ConnectionResolver() {
            @Override
            public <C extends ResolvedConnection> CompletionStage<C> resolve(ConnectionResolutionRequest<C> request) {
                return CompletableFuture.completedFuture((C) AuthenticatedStripeConnection.of(
                    httpClient, secretKey, Optional.empty(), URI.create("https://api.stripe.com"),
                    Optional.empty(), Optional.empty()));
            }
        };
        ConnectorRuntimeContext runtimeCtx = ConnectorRuntimeContext.of(
            "stripe-sandbox-qual", Runnable::run, Clock.systemUTC(), Optional.of(resolver));
        bindings.start(runtimeCtx).toCompletableFuture().join();

        try {
            // 1. create.customer@1 + idempotency replay + get.customer@1
            var createCustomerOp = (CommandOperation<StripeCreateCustomerRequest, StripeOperationConfiguration, StripeCustomer>)
                bindings.requireCommandOperation(bindingName, "create.customer", 1, CommandPolicy.none());
            var customerReq = new StripeCreateCustomerRequest(
                runTag + "@sandbox.mokapot.dev",
                "TPF Sandbox Qualification " + runTag,
                "Automated non-production TPF Stripe connector qualification",
                List.of(new StripeMetadataEntry("tpf_qualification_run", runTag)));
            var custIdentity = new CommandDispatchIdentity("qual-cust-" + runTag, "occ-cust-" + runTag, "1");

            var firstCust = assertInstanceOf(CommandOutcome.Succeeded.class,
                createCustomerOp.dispatch(new CommandInvocation<>(
                    customerReq, new StripeOperationConfiguration(), StripeCustomer.class,
                    ConnectorExecutionContext.empty(), Optional.of(custIdentity))).toCompletableFuture().join());
            StripeCustomer created = (StripeCustomer) firstCust.output();
            assertNotNull(created.customerId());
            assertTrue(created.customerId().startsWith("cus_"));
            assertFalse(created.livemode());

            // Replay with identical CommandDispatchIdentity -> Stripe Idempotency-Key returns same customerId
            var replayCust = assertInstanceOf(CommandOutcome.Succeeded.class,
                createCustomerOp.dispatch(new CommandInvocation<>(
                    customerReq, new StripeOperationConfiguration(), StripeCustomer.class,
                    ConnectorExecutionContext.empty(), Optional.of(custIdentity))).toCompletableFuture().join());
            assertEquals(created.customerId(), ((StripeCustomer) replayCust.output()).customerId());

            var getCustomerOp = (QueryOperation<StripeCustomerLookup, StripeOperationConfiguration, StripeCustomer>)
                bindings.requireQueryOperation(bindingName, "get.customer", 1);
            var fetched = assertInstanceOf(QueryOutcome.Found.class,
                getCustomerOp.query(new QueryInvocation<>(
                    new StripeCustomerLookup(created.customerId()),
                    new StripeOperationConfiguration(),
                    StripeCustomer.class,
                    ConnectorExecutionContext.empty())).toCompletableFuture().join());
            assertEquals(created.customerId(), ((StripeCustomer) fetched.output()).customerId());

            // 2. create.checkout.session@1 with inline price_data + tax_id_collection + customer_update
            var checkoutOp = (CommandOperation<StripeCreateCheckoutSessionRequest, StripeOperationConfiguration, StripeCheckoutSession>)
                bindings.requireCommandOperation(bindingName, "create.checkout.session", 1, CommandPolicy.none());
            var priceData = new StripePriceData(
                "eur", 4900L, "TPF Cloud Starter Qualification", "month", "exclusive", "txcd_10103001");
            var checkoutReq = new StripeCreateCheckoutSessionRequest(
                "subscription",
                created.customerId(),
                null,
                List.of(StripeLineItem.ofPriceData(priceData, 1L)),
                null,
                "https://billing.mokapot.dev/success?run=" + runTag,
                "https://billing.mokapot.dev/cancel?run=" + runTag,
                "org-" + runTag,
                List.of(new StripeMetadataEntry("tpf_qualification_run", runTag)),
                taxEnabled,
                true,
                "auto",
                "auto");
            var chkOutcome = assertInstanceOf(CommandOutcome.Succeeded.class,
                checkoutOp.dispatch(new CommandInvocation<>(
                    checkoutReq, new StripeOperationConfiguration(), StripeCheckoutSession.class,
                    ConnectorExecutionContext.empty(),
                    Optional.of(new CommandDispatchIdentity("qual-chk-" + runTag, "occ-chk-" + runTag, "1"))))
                    .toCompletableFuture().join());
            StripeCheckoutSession session = (StripeCheckoutSession) chkOutcome.output();
            assertTrue(session.sessionId().startsWith("cs_test_"));
            assertNotNull(session.url());
            assertFalse(session.livemode());

            // 3. create.invoice@1 + get.invoice@1 + list.invoices@1 + list.subscriptions@1
            var createInvoiceOp = (CommandOperation<StripeCreateInvoiceRequest, StripeOperationConfiguration, StripeInvoice>)
                bindings.requireCommandOperation(bindingName, "create.invoice", 1, CommandPolicy.none());
            var invReq = new StripeCreateInvoiceRequest(
                created.customerId(), null, "send_invoice", 30,
                "TPF Sandbox draft invoice " + runTag, false,
                List.of(new StripeMetadataEntry("tpf_qualification_run", runTag)), taxEnabled);
            var invOutcome = assertInstanceOf(CommandOutcome.Succeeded.class,
                createInvoiceOp.dispatch(new CommandInvocation<>(
                    invReq, new StripeOperationConfiguration(), StripeInvoice.class,
                    ConnectorExecutionContext.empty(),
                    Optional.of(new CommandDispatchIdentity("qual-inv-" + runTag, "occ-inv-" + runTag, "1"))))
                    .toCompletableFuture().join());
            StripeInvoice invoice = (StripeInvoice) invOutcome.output();
            assertTrue(invoice.invoiceId().startsWith("in_"));
            assertFalse(invoice.livemode());

            var getInvoiceOp = (QueryOperation<StripeInvoiceLookup, StripeOperationConfiguration, StripeInvoice>)
                bindings.requireQueryOperation(bindingName, "get.invoice", 1);
            assertInstanceOf(QueryOutcome.Found.class,
                getInvoiceOp.query(new QueryInvocation<>(
                    new StripeInvoiceLookup(invoice.invoiceId()),
                    new StripeOperationConfiguration(),
                    StripeInvoice.class,
                    ConnectorExecutionContext.empty())).toCompletableFuture().join());

            var listInvoicesOp = (QueryOperation<StripeListInvoicesRequest, StripeOperationConfiguration, StripeInvoicePage>)
                bindings.requireQueryOperation(bindingName, "list.invoices", 1);
            var invoicePage = assertInstanceOf(QueryOutcome.Found.class,
                listInvoicesOp.query(new QueryInvocation<>(
                    new StripeListInvoicesRequest(created.customerId(), null, null, 10, null),
                    new StripeOperationConfiguration(),
                    StripeInvoicePage.class,
                    ConnectorExecutionContext.empty())).toCompletableFuture().join());
            assertTrue(((StripeInvoicePage) invoicePage.output()).invoices().stream()
                .anyMatch(i -> invoice.invoiceId().equals(i.invoiceId())));

            var listSubsOp = (QueryOperation<StripeListSubscriptionsRequest, StripeOperationConfiguration, StripeSubscriptionPage>)
                bindings.requireQueryOperation(bindingName, "list.subscriptions", 1);
            assertInstanceOf(QueryOutcome.Found.class,
                listSubsOp.query(new QueryInvocation<>(
                    new StripeListSubscriptionsRequest(created.customerId(), "all", 10, null),
                    new StripeOperationConfiguration(),
                    StripeSubscriptionPage.class,
                    ConnectorExecutionContext.empty())).toCompletableFuture().join());

            // 4. Optional record.meter.event@1 if Sandbox has a Billing Meter configured
            if (meterEventName != null && !meterEventName.isBlank()) {
                var meterOp = (CommandOperation<StripeRecordMeterEventRequest, StripeOperationConfiguration, StripeMeterEventReceipt>)
                    bindings.requireCommandOperation(bindingName, "record.meter.event", 1, CommandPolicy.none());
                var meterReq = new StripeRecordMeterEventRequest(
                    meterEventName.trim(), created.customerId(), "1", Instant.now());
                var meterOutcome = assertInstanceOf(CommandOutcome.Succeeded.class,
                    meterOp.dispatch(new CommandInvocation<>(
                        meterReq, new StripeOperationConfiguration(), StripeMeterEventReceipt.class,
                        ConnectorExecutionContext.empty(),
                        Optional.of(new CommandDispatchIdentity("qual-mtr-" + runTag, "occ-mtr-" + runTag, "1"))))
                        .toCompletableFuture().join());
                assertEquals(meterEventName.trim(), ((StripeMeterEventReceipt) meterOutcome.output()).eventName());
            }
        } finally {
            bindings.stop(runtimeCtx).toCompletableFuture().join();
        }
    }
}
