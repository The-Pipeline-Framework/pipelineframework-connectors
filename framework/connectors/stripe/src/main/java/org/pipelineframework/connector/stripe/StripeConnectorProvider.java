package org.pipelineframework.connector.stripe;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import io.quarkus.arc.Unremovable;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tools.jackson.databind.JsonNode;
import org.pipelineframework.connector.CommandCapabilities;
import org.pipelineframework.connector.CommandConfirmation;
import org.pipelineframework.connector.CommandDispatchIdentity;
import org.pipelineframework.connector.CommandExecutionPosture;
import org.pipelineframework.connector.CommandInvocation;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandOperation;
import org.pipelineframework.connector.CommandOutcome;
import org.pipelineframework.connector.CommandReconciliationInvocation;
import org.pipelineframework.connector.CommandReconciliationResult;
import org.pipelineframework.connector.CommandRecoveryBinding;
import org.pipelineframework.connector.CommandRecoveryTarget;
import org.pipelineframework.connector.CommandReference;
import org.pipelineframework.connector.CommandReferencePurpose;
import org.pipelineframework.connector.ConnectionResolutionException;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorConfigSchema;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorConfigurationSnapshot;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorOperation;
import org.pipelineframework.connector.ConnectorOperationCallbackDescriptor;
import org.pipelineframework.connector.ConnectorOperationTypeContract;
import org.pipelineframework.connector.ConnectorProvider;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderVersion;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.connector.QueryCapabilities;
import org.pipelineframework.connector.QueryInvocation;
import org.pipelineframework.connector.QueryOperation;
import org.pipelineframework.connector.QueryOutcome;

/**
 * Reusable Tier-3 JVM Stripe Connector provider ({@code stripe.api@1}) exposing 9 idempotent
 * Commands and 5 cacheable Queries over direct async {@link java.net.http.HttpClient}.
 */
@ApplicationScoped
@Unremovable
public final class StripeConnectorProvider implements ConnectorProvider<StripeProviderConfiguration> {
    public static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("stripe.api");
    public static final String CALLBACK_CHECKOUT_COMPLETED = "stripe.checkout.completed";
    public static final String CALLBACK_INVOICE_SETTLED = "stripe.invoice.settled";

    private static final ConnectorConfigSchema<StripeProviderConfiguration> PROVIDER_SCHEMA =
        ConnectorConfigSchema.record(StripeProviderConfiguration.class, "stripe.api.provider", 1);
    private static final ConnectorConfigSchema<StripeOperationConfiguration> OPERATION_SCHEMA =
        ConnectorConfigSchema.record(StripeOperationConfiguration.class, "stripe.api.operation", 1);

    private static final ConnectorOperationCallbackDescriptor CHECKOUT_COMPLETED_CALLBACK =
        new ConnectorOperationCallbackDescriptor(
            CALLBACK_CHECKOUT_COMPLETED,
            new ConnectorOperationTypeContract(StripeWebhookEvent.class.getName(), Optional.empty()),
            false);
    private static final ConnectorOperationCallbackDescriptor INVOICE_SETTLED_CALLBACK =
        new ConnectorOperationCallbackDescriptor(
            CALLBACK_INVOICE_SETTLED,
            new ConnectorOperationTypeContract(StripeWebhookEvent.class.getName(), Optional.empty()),
            false);

    private static final Set<String> FINALIZED_INVOICE_STATUSES = Set.of("open", "paid", "uncollectible", "void");

    private final RuntimeConfiguration runtimeConfig;
    private final AtomicReference<Optional<ActiveBinding>> active = new AtomicReference<>(Optional.empty());
    private final AtomicReference<StripeConfigConnectionResolver> fallbackResolver = new AtomicReference<>();
    private final List<? extends ConnectorOperation> operations = List.of(
        new CreateCustomerOperation(),
        new CreateCheckoutSessionOperation(),
        new CreateBillingPortalSessionOperation(),
        new CreateSubscriptionOperation(),
        new CancelSubscriptionOperation(),
        new RecordMeterEventOperation(),
        new CreateInvoiceOperation(),
        new FinalizeInvoiceOperation(),
        new CreateRefundOperation(),
        new GetCustomerOperation(),
        new GetSubscriptionOperation(),
        new ListSubscriptionsOperation(),
        new GetInvoiceOperation(),
        new ListInvoicesOperation());

    /** Side-effect-free constructor required for build-time connector metadata generation. */
    public StripeConnectorProvider() {
        this(() -> StripeOperationConfiguration.DEFAULT_REQUEST_TIMEOUT);
    }

    @Inject
    StripeConnectorProvider(RuntimeConfiguration runtimeConfig) {
        this.runtimeConfig = Objects.requireNonNull(runtimeConfig, "runtimeConfig must not be null");
    }

    @Override
    public ConnectorProviderId id() {
        return PROVIDER_ID;
    }

    @Override
    public ConnectorProviderVersion version() {
        return new ConnectorProviderVersion(1, 0);
    }

    @Override
    public Optional<ConnectorConfigSchema<StripeProviderConfiguration>> configurationSchema() {
        return Optional.of(PROVIDER_SCHEMA);
    }

    @Override
    public Collection<? extends ConnectorOperation> operations() {
        return operations;
    }

    @Override
    public CompletionStage<Void> start(ConnectorRuntimeContext context, StripeProviderConfiguration configuration) {
        Objects.requireNonNull(context, "ConnectorRuntimeContext must not be null");
        Objects.requireNonNull(configuration, "StripeProviderConfiguration must not be null");
        ConnectorConfigurationSnapshot snapshot = snapshotFor(configuration);
        active.set(Optional.of(new ActiveBinding(context, configuration, snapshot)));
        return CompletableFuture.completedStage(null);
    }

    @Override
    public CompletionStage<Void> stop(ConnectorRuntimeContext context) {
        active.set(Optional.empty());
        return CompletableFuture.completedStage(null);
    }

    private ActiveBinding requireActive() {
        return active.get().orElseThrow(() -> new IllegalStateException("Stripe connector binding is not active"));
    }

    private CompletionStage<AuthenticatedStripeConnection> resolveConnection(
        ActiveBinding binding,
        ConnectorExecutionContext executionContext
    ) {
        Optional<ConnectionResolver> hostResolver = binding.context().connectionResolver();
        if (hostResolver.isPresent()) {
            CompletionStage<AuthenticatedStripeConnection> stage = hostResolver.get().resolve(
                new ConnectionResolutionRequest<>(
                    binding.configuration().connection(),
                    AuthenticatedStripeConnection.class,
                    executionContext));
            return Objects.requireNonNull(stage, "host ConnectionResolver returned a null stage")
                .thenApply(conn -> applyNonSecretOverrides(conn, binding.configuration()));
        }
        try {
            StripeConfigConnectionResolver resolver = fallbackResolver.updateAndGet(
                existing -> existing != null ? existing : new StripeConfigConnectionResolver());
            return CompletableFuture.completedFuture(
                resolver.resolveFromConfig(binding.configuration().connection(), Optional.of(binding.configuration())));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedStage(failure);
        }
    }

    private CompletionStage<AuthenticatedStripeConnection> resolveConnection(
        ConnectorExecutionContext executionContext
    ) {
        return resolveConnection(requireActive(), executionContext);
    }

    private Optional<CommandRecoveryTarget> computeRecoveryTarget(ConnectorExecutionContext executionContext) {
        ActiveBinding binding = requireActive();
        try {
            AuthenticatedStripeConnection connection = resolveConnection(binding, executionContext)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
            return Optional.of(recoveryTargetFor(binding, connection));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        } catch (Exception unavailable) {
            return Optional.empty();
        }
    }

    private static CommandRecoveryTarget recoveryTargetFor(
        ActiveBinding binding,
        AuthenticatedStripeConnection connection
    ) {
        String identity = connection.recoveryDestinationIdentity(
            binding.configuration().connection(), binding.configuration().accountId());
        return new CommandRecoveryTarget(identity, binding.snapshot());
    }

    private Duration effectiveTimeout(StripeOperationConfiguration config) {
        Duration providerDefault = runtimeConfig.requestTimeout() == null
            ? StripeOperationConfiguration.DEFAULT_REQUEST_TIMEOUT
            : runtimeConfig.requestTimeout();
        return config == null ? providerDefault : config.effectiveTimeout(providerDefault);
    }

    private static AuthenticatedStripeConnection applyNonSecretOverrides(
        AuthenticatedStripeConnection resolved,
        StripeProviderConfiguration config
    ) {
        boolean overrideBaseUrl = config.baseUrl().isPresent()
            && resolved.baseUri().equals(AuthenticatedStripeConnection.DEFAULT_BASE_URI);
        boolean overrideVersion = config.stripeVersion().isPresent() && resolved.stripeVersion().isEmpty();
        boolean overrideAccount = config.accountId().isPresent() && resolved.accountId().isEmpty();
        if (!overrideBaseUrl && !overrideVersion && !overrideAccount) {
            return resolved;
        }
        return AuthenticatedStripeConnection.of(
            resolved.httpClient(),
            resolved.apiKey(),
            resolved.webhookSigningSecret(),
            overrideBaseUrl ? java.net.URI.create(config.baseUrl().orElseThrow()) : resolved.baseUri(),
            overrideVersion ? config.stripeVersion() : resolved.stripeVersion(),
            overrideAccount ? config.accountId() : resolved.accountId());
    }

    private static ConnectorConfigurationSnapshot snapshotFor(StripeProviderConfiguration config) {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("connection", config.connection().value());
        config.baseUrl().ifPresent(value -> values.put("baseUrl", value));
        config.stripeVersion().ifPresent(value -> values.put("stripeVersion", value));
        config.accountId().ifPresent(value -> values.put("accountId", value));
        config.webhookToleranceSeconds().ifPresent(value -> values.put("webhookToleranceSeconds", value));
        return ConnectorConfigurationSnapshot.from(PROVIDER_SCHEMA, new ConnectorConfigurationDocument(values), false);
    }

    private static CommandDispatchIdentity requireDispatchIdentity(CommandInvocation<?, ?> invocation, String opId) {
        return invocation.dispatchIdentity().orElseThrow(() -> new IllegalArgumentException(
            "Stripe Command '" + opId + "' requires a deterministic TPF CommandDispatchIdentity"));
    }

    private static CommandCapabilities reconcilableCapabilities(String resourceRefKind) {
        return new CommandCapabilities(
            true,
            true,
            true,
            CommandExecutionPosture.AUTOMATED,
            CommandMachineConfirmation.READ_AFTER_WRITE_VERIFIED,
            false,
            Set.of(resourceRefKind, StripeWireClient.REF_STRIPE_REQUEST, "recovery.target"));
    }

    private static CommandCapabilities idempotentOnlyCapabilities(String resourceRefKind) {
        return new CommandCapabilities(
            true,
            true,
            false,
            CommandExecutionPosture.AUTOMATED,
            CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED,
            false,
            Set.of(resourceRefKind, StripeWireClient.REF_STRIPE_REQUEST));
    }

    private <I, O> CompletionStage<CommandOutcome<O>> executeCommand(
        CommandInvocation<I, StripeOperationConfiguration> invocation,
        String resourceRefKind,
        Function<O, String> resourceIdExtractor,
        CommandSender<I> sender,
        Function<JsonNode, O> decoder
    ) {
        final CommandDispatchIdentity identity;
        try {
            identity = requireDispatchIdentity(invocation, resourceRefKind);
        } catch (RuntimeException invalid) {
            return CompletableFuture.completedFuture(StripeWireClient.classifyCommandException(invalid));
        }
        Duration timeout = effectiveTimeout(invocation.configuration());
        return resolveConnection(invocation.executionContext())
            .thenCompose(connection -> sender.send(connection, invocation.input(), identity, timeout))
            .<CommandOutcome<O>>thenApply(response -> {
                if (!response.is2xx()) {
                    return StripeWireClient.classifyCommandError(response);
                }
                try {
                    O decoded = decoder.apply(StripeWireCodec.readJson(response.body()));
                    return StripeWireClient.succeeded(
                        decoded, resourceRefKind, resourceIdExtractor.apply(decoded), response);
                } catch (RuntimeException decodeFailure) {
                    // The 2xx write already landed at Stripe; never misclassify as pre-send invalid-request.
                    return new CommandOutcome.Ambiguous<>(
                        "stripe-response-decode-failed", response.requestReferences());
                }
            })
            .exceptionally(StripeWireClient::classifyCommandException);
    }

    private <I, O> CompletionStage<CommandReconciliationResult<O>> reconcileByMetadata(
        CommandReconciliationInvocation<I, StripeOperationConfiguration> reconciliation,
        String resourceRefKind,
        Function<AuthenticatedStripeConnection, CompletionStage<StripeWireClient.RawResponse>> inquiry,
        Function<JsonNode, O> itemDecoder,
        Function<O, String> resourceIdExtractor,
        Function<O, List<StripeMetadataEntry>> metadataExtractor
    ) {
        CommandInvocation<I, StripeOperationConfiguration> invocation = reconciliation.invocation();
        CommandRecoveryBinding binding = reconciliation.binding();
        ActiveBinding activeBinding = requireActive();
        String expectedRequestSha = StripeWireCodec.canonicalInputSha256(invocation.input());
        return resolveConnection(activeBinding, invocation.executionContext())
            .thenCompose(connection -> {
                if (!recoveryTargetFor(activeBinding, connection).equals(binding.target())) {
                    return CompletableFuture.completedFuture(
                        new CommandReconciliationResult.Unresolved<O>("target-mismatch"));
                }
                return inquiry.apply(connection).<CommandReconciliationResult<O>>thenApply(response -> {
                    if (!response.is2xx()) {
                        return new CommandReconciliationResult.Unresolved<O>(
                            response.statusCode() == 429 ? "stripe-rate-limited" : "inquiry-unavailable");
                    }
                    JsonNode root = StripeWireCodec.readJson(response.body());
                    JsonNode data = root.path("data");
                    if (!data.isArray()) {
                        return new CommandReconciliationResult.Unresolved<O>("inquiry-malformed");
                    }
                    boolean hasMore = root.path("has_more").asBoolean(false)
                        || StripeWireCodec.text(root, "next_page") != null;
                    List<O> matches = new ArrayList<>();
                    for (JsonNode entry : data) {
                        O candidate = itemDecoder.apply(entry);
                        if (StripeWireCodec.matchesCorrelationMetadata(
                            metadataExtractor.apply(candidate),
                            binding.commandId(),
                            binding.occurrenceId(),
                            expectedRequestSha)) {
                            matches.add(candidate);
                        }
                    }
                    if (matches.size() > 1) {
                        return new CommandReconciliationResult.Unresolved<O>("ambiguous-multiple-matches");
                    }
                    if (hasMore) {
                        return new CommandReconciliationResult.Unresolved<O>("inquiry-incomplete-page");
                    }
                    if (matches.isEmpty()) {
                        return new CommandReconciliationResult.Unresolved<O>("not-found-yet");
                    }
                    O confirmed = matches.get(0);
                    String resourceId = resourceIdExtractor.apply(confirmed);
                    CommandReference receipt = new CommandReference(
                        resourceRefKind, resourceId, CommandReferencePurpose.RECONCILIATION);
                    List<CommandReference> refs = new ArrayList<>();
                    refs.add(receipt);
                    refs.addAll(response.requestReferences());
                    CommandOutcome.Succeeded<O> outcome = new CommandOutcome.Succeeded<>(
                        confirmed,
                        new CommandConfirmation(CommandMachineConfirmation.READ_AFTER_WRITE_VERIFIED, false),
                        refs);
                    return new CommandReconciliationResult.ConfirmedSucceeded<>(binding, outcome, receipt);
                });
            })
            .exceptionally(ignored -> new CommandReconciliationResult.Unresolved<>("inquiry-transport-error"));
    }

    private <I, O> CompletionStage<QueryOutcome<O>> executeQuery(
        QueryInvocation<I, StripeOperationConfiguration, O> invocation,
        boolean treat404AsNotFound,
        QuerySender<I> sender,
        Function<JsonNode, O> decoder
    ) {
        Duration timeout = effectiveTimeout(invocation.configuration());
        return resolveConnection(invocation.executionContext())
            .thenCompose(connection -> sender.send(connection, invocation.input(), timeout))
            .<QueryOutcome<O>>thenApply(response -> {
                if (!response.is2xx()) {
                    return StripeWireClient.classifyQueryError(response, treat404AsNotFound);
                }
                return new QueryOutcome.Found<>(decoder.apply(StripeWireCodec.readJson(response.body())));
            })
            .exceptionally(StripeWireClient::classifyQueryException);
    }

    // -------------------------------------------------------------------------
    // Command Operations (9)
    // -------------------------------------------------------------------------

    private final class CreateCustomerOperation
        implements CommandOperation<StripeCreateCustomerRequest, StripeOperationConfiguration, StripeCustomer> {
        private static final String REF = "stripe.customer";

        @Override public String id() { return "create.customer"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() { return reconcilableCapabilities(REF); }

        @Override
        public Optional<CommandRecoveryTarget> recoveryTarget(
            CommandInvocation<StripeCreateCustomerRequest, StripeOperationConfiguration> invocation
        ) {
            return computeRecoveryTarget(invocation.executionContext());
        }

        @Override
        public CompletionStage<CommandOutcome<StripeCustomer>> dispatch(
            CommandInvocation<StripeCreateCustomerRequest, StripeOperationConfiguration> invocation
        ) {
            return executeCommand(invocation, REF, StripeCustomer::customerId, (conn, req, identity, timeout) -> {
                Map<String, String> form = new LinkedHashMap<>();
                if (req.email() != null) form.put("email", req.email());
                if (req.name() != null) form.put("name", req.name());
                if (req.description() != null) form.put("description", req.description());
                StripeWireCodec.appendMetadata(form, req.metadata(), identity.commandId(), identity.occurrenceId(),
                    StripeWireCodec.canonicalInputSha256(req));
                return StripeWireClient.postForm(
                    conn, "/v1/customers", form, Optional.of(identity.providerIdempotencyKey()), timeout);
            }, StripeWireCodec::decodeCustomer);
        }

        @Override
        public CompletionStage<CommandReconciliationResult<StripeCustomer>> reconcile(
            CommandReconciliationInvocation<StripeCreateCustomerRequest, StripeOperationConfiguration> invocation
        ) {
            Duration timeout = effectiveTimeout(invocation.invocation().configuration());
            String occurrenceId = invocation.binding().occurrenceId();
            String escapedOccurrence = occurrenceId.replace("\\", "\\\\").replace("'", "\\'");
            Map<String, String> query = Map.of(
                "query", "metadata['" + StripeValues.META_OCCURRENCE_ID + "']:'" + escapedOccurrence + "'",
                "limit", "5");
            return reconcileByMetadata(
                invocation,
                REF,
                conn -> StripeWireClient.get(conn, "/v1/customers/search", query, timeout),
                StripeWireCodec::decodeCustomer,
                StripeCustomer::customerId,
                StripeCustomer::metadata);
        }
    }

    private final class CreateCheckoutSessionOperation
        implements CommandOperation<StripeCreateCheckoutSessionRequest, StripeOperationConfiguration, StripeCheckoutSession> {
        private static final String REF = "stripe.checkout.session";

        @Override public String id() { return "create.checkout.session"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() { return reconcilableCapabilities(REF); }
        @Override public List<ConnectorOperationCallbackDescriptor> callbacks() {
            return List.of(CHECKOUT_COMPLETED_CALLBACK);
        }

        @Override
        public Optional<CommandRecoveryTarget> recoveryTarget(
            CommandInvocation<StripeCreateCheckoutSessionRequest, StripeOperationConfiguration> invocation
        ) {
            return computeRecoveryTarget(invocation.executionContext());
        }

        @Override
        public CompletionStage<CommandOutcome<StripeCheckoutSession>> dispatch(
            CommandInvocation<StripeCreateCheckoutSessionRequest, StripeOperationConfiguration> invocation
        ) {
            return executeCommand(invocation, REF, StripeCheckoutSession::sessionId, (conn, req, identity, timeout) -> {
                Map<String, String> form = new LinkedHashMap<>();
                form.put("mode", req.mode());
                form.put("success_url", req.successUrl());
                if (req.currency() != null) form.put("currency", req.currency());
                if (req.cancelUrl() != null) form.put("cancel_url", req.cancelUrl());
                if (req.customerId() != null) form.put("customer", req.customerId());
                if (req.customerEmail() != null) form.put("customer_email", req.customerEmail());
                if (req.clientReferenceId() != null) form.put("client_reference_id", req.clientReferenceId());
                for (int i = 0; i < req.lineItems().size(); i++) {
                    StripeLineItem item = req.lineItems().get(i);
                    String prefix = "line_items[" + i + "]";
                    if (item.priceId() != null) {
                        form.put(prefix + "[price]", item.priceId());
                    } else if (item.priceData() != null) {
                        StripePriceData pd = item.priceData();
                        form.put(prefix + "[price_data][currency]", pd.currency());
                        form.put(prefix + "[price_data][unit_amount]", Long.toString(pd.unitAmountMinor()));
                        form.put(prefix + "[price_data][product_data][name]", pd.productName());
                        if (pd.taxCode() != null) {
                            form.put(prefix + "[price_data][product_data][tax_code]", pd.taxCode());
                        }
                        if (pd.recurringInterval() != null) {
                            form.put(prefix + "[price_data][recurring][interval]", pd.recurringInterval());
                        }
                        if (pd.taxBehavior() != null) {
                            form.put(prefix + "[price_data][tax_behavior]", pd.taxBehavior());
                        }
                    }
                    form.put(prefix + "[quantity]", Long.toString(item.quantity()));
                }
                if (req.automaticTax()) {
                    form.put("automatic_tax[enabled]", "true");
                }
                if (req.taxIdCollection()) {
                    form.put("tax_id_collection[enabled]", "true");
                }
                if (req.customerUpdateAddress() != null) {
                    form.put("customer_update[address]", req.customerUpdateAddress());
                }
                if (req.customerUpdateName() != null) {
                    form.put("customer_update[name]", req.customerUpdateName());
                }
                StripeWireCodec.appendMetadata(form, req.metadata(), identity.commandId(), identity.occurrenceId(),
                    StripeWireCodec.canonicalInputSha256(req));
                return StripeWireClient.postForm(
                    conn, "/v1/checkout/sessions", form, Optional.of(identity.providerIdempotencyKey()), timeout);
            }, StripeWireCodec::decodeCheckoutSession);
        }

        @Override
        public CompletionStage<CommandReconciliationResult<StripeCheckoutSession>> reconcile(
            CommandReconciliationInvocation<StripeCreateCheckoutSessionRequest, StripeOperationConfiguration> invocation
        ) {
            Duration timeout = effectiveTimeout(invocation.invocation().configuration());
            StripeCreateCheckoutSessionRequest req = invocation.invocation().input();
            Map<String, String> query = new LinkedHashMap<>();
            query.put("limit", "100");
            if (req.customerId() != null) query.put("customer", req.customerId());
            return reconcileByMetadata(
                invocation,
                REF,
                conn -> StripeWireClient.get(conn, "/v1/checkout/sessions", query, timeout),
                StripeWireCodec::decodeCheckoutSession,
                StripeCheckoutSession::sessionId,
                StripeCheckoutSession::metadata);
        }
    }

    private final class CreateBillingPortalSessionOperation
        implements CommandOperation<StripeCreateBillingPortalSessionRequest, StripeOperationConfiguration, StripeBillingPortalSession> {
        private static final String REF = "stripe.billing.portal.session";

        @Override public String id() { return "create.billing.portal.session"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() { return idempotentOnlyCapabilities(REF); }

        @Override
        public CompletionStage<CommandOutcome<StripeBillingPortalSession>> dispatch(
            CommandInvocation<StripeCreateBillingPortalSessionRequest, StripeOperationConfiguration> invocation
        ) {
            return executeCommand(invocation, REF, StripeBillingPortalSession::sessionId,
                (conn, req, identity, timeout) -> {
                    Map<String, String> form = new LinkedHashMap<>();
                    form.put("customer", req.customerId());
                    if (req.returnUrl() != null) form.put("return_url", req.returnUrl());
                    if (req.configurationId() != null) form.put("configuration", req.configurationId());
                    return StripeWireClient.postForm(
                        conn, "/v1/billing_portal/sessions", form,
                        Optional.of(identity.providerIdempotencyKey()), timeout);
                }, StripeWireCodec::decodeBillingPortalSession);
        }
    }

    private final class CreateSubscriptionOperation
        implements CommandOperation<StripeCreateSubscriptionRequest, StripeOperationConfiguration, StripeSubscription> {
        private static final String REF = "stripe.subscription";

        @Override public String id() { return "create.subscription"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() { return reconcilableCapabilities(REF); }

        @Override
        public Optional<CommandRecoveryTarget> recoveryTarget(
            CommandInvocation<StripeCreateSubscriptionRequest, StripeOperationConfiguration> invocation
        ) {
            return computeRecoveryTarget(invocation.executionContext());
        }

        @Override
        public CompletionStage<CommandOutcome<StripeSubscription>> dispatch(
            CommandInvocation<StripeCreateSubscriptionRequest, StripeOperationConfiguration> invocation
        ) {
            return executeCommand(invocation, REF, StripeSubscription::subscriptionId, (conn, req, identity, timeout) -> {
                Map<String, String> form = new LinkedHashMap<>();
                form.put("customer", req.customerId());
                for (int i = 0; i < req.items().size(); i++) {
                    StripeLineItem item = req.items().get(i);
                    form.put("items[" + i + "][price]", item.priceId());
                    form.put("items[" + i + "][quantity]", Long.toString(item.quantity()));
                }
                if (req.collectionMethod() != null) form.put("collection_method", req.collectionMethod());
                if (req.daysUntilDue() > 0) form.put("days_until_due", Integer.toString(req.daysUntilDue()));
                if (req.automaticTax()) form.put("automatic_tax[enabled]", "true");
                StripeWireCodec.appendMetadata(form, req.metadata(), identity.commandId(), identity.occurrenceId(),
                    StripeWireCodec.canonicalInputSha256(req));
                return StripeWireClient.postForm(
                    conn, "/v1/subscriptions", form, Optional.of(identity.providerIdempotencyKey()), timeout);
            }, StripeWireCodec::decodeSubscription);
        }

        @Override
        public CompletionStage<CommandReconciliationResult<StripeSubscription>> reconcile(
            CommandReconciliationInvocation<StripeCreateSubscriptionRequest, StripeOperationConfiguration> invocation
        ) {
            Duration timeout = effectiveTimeout(invocation.invocation().configuration());
            Map<String, String> query = new LinkedHashMap<>();
            query.put("customer", invocation.invocation().input().customerId());
            query.put("status", "all");
            query.put("limit", "100");
            return reconcileByMetadata(
                invocation,
                REF,
                conn -> StripeWireClient.get(conn, "/v1/subscriptions", query, timeout),
                StripeWireCodec::decodeSubscription,
                StripeSubscription::subscriptionId,
                StripeSubscription::metadata);
        }
    }

    private final class CancelSubscriptionOperation
        implements CommandOperation<StripeCancelSubscriptionRequest, StripeOperationConfiguration, StripeSubscription> {
        private static final String REF = "stripe.subscription";

        @Override public String id() { return "cancel.subscription"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() {
            // Immediate cancellation uses HTTP DELETE, on which Stripe v1 ignores Idempotency-Key.
            return new CommandCapabilities(
                true,
                false,
                true,
                CommandExecutionPosture.AUTOMATED,
                CommandMachineConfirmation.READ_AFTER_WRITE_VERIFIED,
                false,
                Set.of(REF, StripeWireClient.REF_STRIPE_REQUEST, "recovery.target"));
        }

        @Override
        public Optional<CommandRecoveryTarget> recoveryTarget(
            CommandInvocation<StripeCancelSubscriptionRequest, StripeOperationConfiguration> invocation
        ) {
            return computeRecoveryTarget(invocation.executionContext());
        }

        @Override
        public CompletionStage<CommandOutcome<StripeSubscription>> dispatch(
            CommandInvocation<StripeCancelSubscriptionRequest, StripeOperationConfiguration> invocation
        ) {
            return executeCommand(invocation, REF, StripeSubscription::subscriptionId, (conn, req, identity, timeout) -> {
                String path = "/v1/subscriptions/" + StripeWireCodec.encodePathSegment(req.subscriptionId());
                if (req.cancelAtPeriodEnd()) {
                    Map<String, String> form = new LinkedHashMap<>();
                    form.put("cancel_at_period_end", "true");
                    StripeWireCodec.appendMetadata(form, List.of(), identity.commandId(), identity.occurrenceId(),
                        StripeWireCodec.canonicalInputSha256(req));
                    return StripeWireClient.postForm(
                        conn, path, form, Optional.of(identity.providerIdempotencyKey()), timeout);
                }
                Map<String, String> params = new LinkedHashMap<>();
                if (req.prorate()) {
                    params.put("prorate", "true");
                }
                return StripeWireClient.deleteForm(
                    conn, path, params, Optional.of(identity.providerIdempotencyKey()), timeout);
            }, StripeWireCodec::decodeSubscription);
        }

        @Override
        public CompletionStage<CommandReconciliationResult<StripeSubscription>> reconcile(
            CommandReconciliationInvocation<StripeCancelSubscriptionRequest, StripeOperationConfiguration> reconciliation
        ) {
            CommandInvocation<StripeCancelSubscriptionRequest, StripeOperationConfiguration> inv =
                reconciliation.invocation();
            CommandRecoveryBinding binding = reconciliation.binding();
            ActiveBinding activeBinding = requireActive();
            Duration timeout = effectiveTimeout(inv.configuration());
            StripeCancelSubscriptionRequest req = inv.input();
            String expectedSha = StripeWireCodec.canonicalInputSha256(req);
            String path = "/v1/subscriptions/" + StripeWireCodec.encodePathSegment(req.subscriptionId());
            return resolveConnection(activeBinding, inv.executionContext())
                .thenCompose(conn -> {
                    if (!recoveryTargetFor(activeBinding, conn).equals(binding.target())) {
                        return CompletableFuture.completedFuture(
                            new CommandReconciliationResult.Unresolved<StripeSubscription>("target-mismatch"));
                    }
                    return StripeWireClient.get(conn, path, Map.of(), timeout)
                        .<CommandReconciliationResult<StripeSubscription>>thenApply(response -> {
                        if (!response.is2xx()) {
                            return new CommandReconciliationResult.Unresolved<StripeSubscription>("inquiry-unavailable");
                        }
                        StripeSubscription sub = StripeWireCodec.decodeSubscription(
                            StripeWireCodec.readJson(response.body()));
                        boolean confirmed = req.cancelAtPeriodEnd()
                            ? ((sub.cancelAtPeriodEnd() || "canceled".equals(sub.status()))
                                && StripeWireCodec.matchesCorrelationMetadata(
                                    sub.metadata(), binding.commandId(), binding.occurrenceId(), expectedSha))
                            : "canceled".equals(sub.status());
                        if (!confirmed) {
                            return new CommandReconciliationResult.Unresolved<StripeSubscription>(
                                "subscription-not-canceled");
                        }
                        CommandReference receipt = new CommandReference(
                            REF, sub.subscriptionId(), CommandReferencePurpose.RECONCILIATION);
                        List<CommandReference> refs = new ArrayList<>();
                        refs.add(receipt);
                        refs.addAll(response.requestReferences());
                        CommandOutcome.Succeeded<StripeSubscription> outcome = new CommandOutcome.Succeeded<>(
                            sub,
                            new CommandConfirmation(CommandMachineConfirmation.READ_AFTER_WRITE_VERIFIED, false),
                            refs);
                        return new CommandReconciliationResult.ConfirmedSucceeded<>(binding, outcome, receipt);
                    });
                })
                .exceptionally(ignored -> new CommandReconciliationResult.Unresolved<>("inquiry-transport-error"));
        }
    }

    private final class RecordMeterEventOperation
        implements CommandOperation<StripeRecordMeterEventRequest, StripeOperationConfiguration, StripeMeterEventReceipt> {
        private static final String REF = "stripe.meter.event";

        @Override public String id() { return "record.meter.event"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() { return idempotentOnlyCapabilities(REF); }

        @Override
        public CompletionStage<CommandOutcome<StripeMeterEventReceipt>> dispatch(
            CommandInvocation<StripeRecordMeterEventRequest, StripeOperationConfiguration> invocation
        ) {
            final CommandDispatchIdentity identity;
            try {
                identity = requireDispatchIdentity(invocation, id());
            } catch (RuntimeException invalid) {
                return CompletableFuture.completedFuture(StripeWireClient.classifyCommandException(invalid));
            }
            String idempotencyKey = identity.providerIdempotencyKey();
            return executeCommand(invocation, REF, StripeMeterEventReceipt::identifier,
                (conn, req, id, timeout) -> {
                    Map<String, String> form = new LinkedHashMap<>();
                    form.put("event_name", req.eventName());
                    form.put("identifier", idempotencyKey);
                    form.put("payload[stripe_customer_id]", req.stripeCustomerId());
                    form.put("payload[value]", req.value());
                    if (req.timestamp() != null) {
                        form.put("timestamp", Long.toString(req.timestamp().getEpochSecond()));
                    }
                    return StripeWireClient.postForm(
                        conn, "/v1/billing/meter_events", form, Optional.of(idempotencyKey), timeout);
                },
                node -> StripeWireCodec.decodeMeterEventReceipt(node, idempotencyKey));
        }
    }

    private final class CreateInvoiceOperation
        implements CommandOperation<StripeCreateInvoiceRequest, StripeOperationConfiguration, StripeInvoice> {
        private static final String REF = "stripe.invoice";

        @Override public String id() { return "create.invoice"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() { return reconcilableCapabilities(REF); }
        @Override public List<ConnectorOperationCallbackDescriptor> callbacks() {
            return List.of(INVOICE_SETTLED_CALLBACK);
        }

        @Override
        public Optional<CommandRecoveryTarget> recoveryTarget(
            CommandInvocation<StripeCreateInvoiceRequest, StripeOperationConfiguration> invocation
        ) {
            return computeRecoveryTarget(invocation.executionContext());
        }

        @Override
        public CompletionStage<CommandOutcome<StripeInvoice>> dispatch(
            CommandInvocation<StripeCreateInvoiceRequest, StripeOperationConfiguration> invocation
        ) {
            return executeCommand(invocation, REF, StripeInvoice::invoiceId, (conn, req, identity, timeout) -> {
                Map<String, String> form = new LinkedHashMap<>();
                form.put("customer", req.customerId());
                if (req.subscriptionId() != null) form.put("subscription", req.subscriptionId());
                if (req.collectionMethod() != null) form.put("collection_method", req.collectionMethod());
                if (req.daysUntilDue() > 0) form.put("days_until_due", Integer.toString(req.daysUntilDue()));
                if (req.description() != null) form.put("description", req.description());
                form.put("auto_advance", Boolean.toString(req.autoAdvance()));
                if (req.automaticTax()) form.put("automatic_tax[enabled]", "true");
                StripeWireCodec.appendMetadata(form, req.metadata(), identity.commandId(), identity.occurrenceId(),
                    StripeWireCodec.canonicalInputSha256(req));
                return StripeWireClient.postForm(
                    conn, "/v1/invoices", form, Optional.of(identity.providerIdempotencyKey()), timeout);
            }, StripeWireCodec::decodeInvoice);
        }

        @Override
        public CompletionStage<CommandReconciliationResult<StripeInvoice>> reconcile(
            CommandReconciliationInvocation<StripeCreateInvoiceRequest, StripeOperationConfiguration> invocation
        ) {
            Duration timeout = effectiveTimeout(invocation.invocation().configuration());
            Map<String, String> query = new LinkedHashMap<>();
            query.put("customer", invocation.invocation().input().customerId());
            query.put("limit", "100");
            return reconcileByMetadata(
                invocation,
                REF,
                conn -> StripeWireClient.get(conn, "/v1/invoices", query, timeout),
                StripeWireCodec::decodeInvoice,
                StripeInvoice::invoiceId,
                StripeInvoice::metadata);
        }
    }

    private final class FinalizeInvoiceOperation
        implements CommandOperation<StripeFinalizeInvoiceRequest, StripeOperationConfiguration, StripeInvoice> {
        private static final String REF = "stripe.invoice";

        @Override public String id() { return "finalize.invoice"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() { return reconcilableCapabilities(REF); }
        @Override public List<ConnectorOperationCallbackDescriptor> callbacks() {
            return List.of(INVOICE_SETTLED_CALLBACK);
        }

        @Override
        public Optional<CommandRecoveryTarget> recoveryTarget(
            CommandInvocation<StripeFinalizeInvoiceRequest, StripeOperationConfiguration> invocation
        ) {
            return computeRecoveryTarget(invocation.executionContext());
        }

        @Override
        public CompletionStage<CommandOutcome<StripeInvoice>> dispatch(
            CommandInvocation<StripeFinalizeInvoiceRequest, StripeOperationConfiguration> invocation
        ) {
            return executeCommand(invocation, REF, StripeInvoice::invoiceId, (conn, req, identity, timeout) -> {
                String path = "/v1/invoices/" + StripeWireCodec.encodePathSegment(req.invoiceId()) + "/finalize";
                Map<String, String> form = new LinkedHashMap<>();
                form.put("auto_advance", Boolean.toString(req.autoAdvance()));
                return StripeWireClient.postForm(
                    conn, path, form, Optional.of(identity.providerIdempotencyKey()), timeout);
            }, StripeWireCodec::decodeInvoice);
        }

        @Override
        public CompletionStage<CommandReconciliationResult<StripeInvoice>> reconcile(
            CommandReconciliationInvocation<StripeFinalizeInvoiceRequest, StripeOperationConfiguration> reconciliation
        ) {
            CommandInvocation<StripeFinalizeInvoiceRequest, StripeOperationConfiguration> inv =
                reconciliation.invocation();
            CommandRecoveryBinding binding = reconciliation.binding();
            ActiveBinding activeBinding = requireActive();
            Duration timeout = effectiveTimeout(inv.configuration());
            String path = "/v1/invoices/" + StripeWireCodec.encodePathSegment(inv.input().invoiceId());
            return resolveConnection(activeBinding, inv.executionContext())
                .thenCompose(conn -> {
                    if (!recoveryTargetFor(activeBinding, conn).equals(binding.target())) {
                        return CompletableFuture.completedFuture(
                            new CommandReconciliationResult.Unresolved<StripeInvoice>("target-mismatch"));
                    }
                    return StripeWireClient.get(conn, path, Map.of(), timeout)
                        .<CommandReconciliationResult<StripeInvoice>>thenApply(response -> {
                        if (!response.is2xx()) {
                            return new CommandReconciliationResult.Unresolved<StripeInvoice>("inquiry-unavailable");
                        }
                        JsonNode invoiceJson = StripeWireCodec.readJson(response.body());
                        StripeInvoice invoice = StripeWireCodec.decodeInvoice(invoiceJson);
                        if (invoice.status() == null || !FINALIZED_INVOICE_STATUSES.contains(invoice.status())) {
                            return new CommandReconciliationResult.Unresolved<StripeInvoice>("invoice-still-draft");
                        }
                        JsonNode autoAdvanceNode = invoiceJson.get("auto_advance");
                        if (autoAdvanceNode == null || !autoAdvanceNode.isBoolean()
                            || autoAdvanceNode.booleanValue() != inv.input().autoAdvance()) {
                            return new CommandReconciliationResult.Unresolved<StripeInvoice>(
                                "invoice-auto-advance-mismatch");
                        }
                        CommandReference receipt = new CommandReference(
                            REF, invoice.invoiceId(), CommandReferencePurpose.RECONCILIATION);
                        List<CommandReference> refs = new ArrayList<>();
                        refs.add(receipt);
                        refs.addAll(response.requestReferences());
                        CommandOutcome.Succeeded<StripeInvoice> outcome = new CommandOutcome.Succeeded<>(
                            invoice,
                            new CommandConfirmation(CommandMachineConfirmation.READ_AFTER_WRITE_VERIFIED, false),
                            refs);
                        return new CommandReconciliationResult.ConfirmedSucceeded<>(binding, outcome, receipt);
                    });
                })
                .exceptionally(ignored -> new CommandReconciliationResult.Unresolved<>("inquiry-transport-error"));
        }
    }

    private final class CreateRefundOperation
        implements CommandOperation<StripeCreateRefundRequest, StripeOperationConfiguration, StripeRefund> {
        private static final String REF = "stripe.refund";

        @Override public String id() { return "create.refund"; }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }
        @Override public CommandCapabilities capabilities() { return reconcilableCapabilities(REF); }

        @Override
        public Optional<CommandRecoveryTarget> recoveryTarget(
            CommandInvocation<StripeCreateRefundRequest, StripeOperationConfiguration> invocation
        ) {
            return computeRecoveryTarget(invocation.executionContext());
        }

        @Override
        public CompletionStage<CommandOutcome<StripeRefund>> dispatch(
            CommandInvocation<StripeCreateRefundRequest, StripeOperationConfiguration> invocation
        ) {
            return executeCommand(invocation, REF, StripeRefund::refundId, (conn, req, identity, timeout) -> {
                Map<String, String> form = new LinkedHashMap<>();
                if (req.paymentIntentId() != null) form.put("payment_intent", req.paymentIntentId());
                if (req.chargeId() != null) form.put("charge", req.chargeId());
                if (req.amountMinor() > 0) form.put("amount", Long.toString(req.amountMinor()));
                if (req.reason() != null) form.put("reason", req.reason());
                StripeWireCodec.appendMetadata(form, req.metadata(), identity.commandId(), identity.occurrenceId(),
                    StripeWireCodec.canonicalInputSha256(req));
                return StripeWireClient.postForm(
                    conn, "/v1/refunds", form, Optional.of(identity.providerIdempotencyKey()), timeout);
            }, StripeWireCodec::decodeRefund);
        }

        @Override
        public CompletionStage<CommandReconciliationResult<StripeRefund>> reconcile(
            CommandReconciliationInvocation<StripeCreateRefundRequest, StripeOperationConfiguration> invocation
        ) {
            Duration timeout = effectiveTimeout(invocation.invocation().configuration());
            StripeCreateRefundRequest req = invocation.invocation().input();
            Map<String, String> query = new LinkedHashMap<>();
            query.put("limit", "100");
            if (req.paymentIntentId() != null) query.put("payment_intent", req.paymentIntentId());
            if (req.chargeId() != null) query.put("charge", req.chargeId());
            return reconcileByMetadata(
                invocation,
                REF,
                conn -> StripeWireClient.get(conn, "/v1/refunds", query, timeout),
                StripeWireCodec::decodeRefund,
                StripeRefund::refundId,
                StripeRefund::metadata);
        }
    }

    // -------------------------------------------------------------------------
    // Query Operations (5)
    // -------------------------------------------------------------------------

    private final class GetCustomerOperation
        implements QueryOperation<StripeCustomerLookup, StripeOperationConfiguration, StripeCustomer> {
        @Override public String id() { return "get.customer"; }
        @Override public QueryCapabilities capabilities() { return QueryCapabilities.cacheable(); }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }

        @Override
        public CompletionStage<QueryOutcome<StripeCustomer>> query(
            QueryInvocation<StripeCustomerLookup, StripeOperationConfiguration, StripeCustomer> invocation
        ) {
            return executeQuery(invocation, true, (conn, req, timeout) -> StripeWireClient.get(
                conn, "/v1/customers/" + StripeWireCodec.encodePathSegment(req.customerId()), Map.of(), timeout),
                StripeWireCodec::decodeCustomer);
        }
    }

    private final class GetSubscriptionOperation
        implements QueryOperation<StripeSubscriptionLookup, StripeOperationConfiguration, StripeSubscription> {
        @Override public String id() { return "get.subscription"; }
        @Override public QueryCapabilities capabilities() { return QueryCapabilities.cacheable(); }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }

        @Override
        public CompletionStage<QueryOutcome<StripeSubscription>> query(
            QueryInvocation<StripeSubscriptionLookup, StripeOperationConfiguration, StripeSubscription> invocation
        ) {
            return executeQuery(invocation, true, (conn, req, timeout) -> StripeWireClient.get(
                conn, "/v1/subscriptions/" + StripeWireCodec.encodePathSegment(req.subscriptionId()),
                Map.of(), timeout),
                StripeWireCodec::decodeSubscription);
        }
    }

    private final class ListSubscriptionsOperation
        implements QueryOperation<StripeListSubscriptionsRequest, StripeOperationConfiguration, StripeSubscriptionPage> {
        @Override public String id() { return "list.subscriptions"; }
        @Override public QueryCapabilities capabilities() { return QueryCapabilities.cacheable(); }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }

        @Override
        public CompletionStage<QueryOutcome<StripeSubscriptionPage>> query(
            QueryInvocation<StripeListSubscriptionsRequest, StripeOperationConfiguration, StripeSubscriptionPage> invocation
        ) {
            return executeQuery(invocation, false, (conn, req, timeout) -> {
                Map<String, String> query = new LinkedHashMap<>();
                query.put("limit", Integer.toString(req.limit()));
                if (req.customerId() != null) query.put("customer", req.customerId());
                if (req.status() != null) query.put("status", req.status());
                if (req.startingAfter() != null) query.put("starting_after", req.startingAfter());
                return StripeWireClient.get(conn, "/v1/subscriptions", query, timeout);
            }, StripeWireCodec::decodeSubscriptionPage);
        }
    }

    private final class GetInvoiceOperation
        implements QueryOperation<StripeInvoiceLookup, StripeOperationConfiguration, StripeInvoice> {
        @Override public String id() { return "get.invoice"; }
        @Override public QueryCapabilities capabilities() { return QueryCapabilities.cacheable(); }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }

        @Override
        public CompletionStage<QueryOutcome<StripeInvoice>> query(
            QueryInvocation<StripeInvoiceLookup, StripeOperationConfiguration, StripeInvoice> invocation
        ) {
            return executeQuery(invocation, true, (conn, req, timeout) -> StripeWireClient.get(
                conn, "/v1/invoices/" + StripeWireCodec.encodePathSegment(req.invoiceId()), Map.of(), timeout),
                StripeWireCodec::decodeInvoice);
        }
    }

    private final class ListInvoicesOperation
        implements QueryOperation<StripeListInvoicesRequest, StripeOperationConfiguration, StripeInvoicePage> {
        @Override public String id() { return "list.invoices"; }
        @Override public QueryCapabilities capabilities() { return QueryCapabilities.cacheable(); }
        @Override public Optional<ConnectorConfigSchema<StripeOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }

        @Override
        public CompletionStage<QueryOutcome<StripeInvoicePage>> query(
            QueryInvocation<StripeListInvoicesRequest, StripeOperationConfiguration, StripeInvoicePage> invocation
        ) {
            return executeQuery(invocation, false, (conn, req, timeout) -> {
                Map<String, String> query = new LinkedHashMap<>();
                query.put("limit", Integer.toString(req.limit()));
                if (req.customerId() != null) query.put("customer", req.customerId());
                if (req.subscriptionId() != null) query.put("subscription", req.subscriptionId());
                if (req.status() != null) query.put("status", req.status());
                if (req.startingAfter() != null) query.put("starting_after", req.startingAfter());
                return StripeWireClient.get(conn, "/v1/invoices", query, timeout);
            }, StripeWireCodec::decodeInvoicePage);
        }
    }

    @FunctionalInterface
    private interface CommandSender<I> {
        CompletionStage<StripeWireClient.RawResponse> send(
            AuthenticatedStripeConnection connection,
            I input,
            CommandDispatchIdentity identity,
            Duration timeout);
    }

    @FunctionalInterface
    private interface QuerySender<I> {
        CompletionStage<StripeWireClient.RawResponse> send(
            AuthenticatedStripeConnection connection,
            I input,
            Duration timeout);
    }

    private record ActiveBinding(
        ConnectorRuntimeContext context,
        StripeProviderConfiguration configuration,
        ConnectorConfigurationSnapshot snapshot
    ) {
    }

    @ConfigMapping(prefix = "pipeline.stripe")
    interface RuntimeConfiguration {
        /** Maximum duration of a single Stripe HTTP attempt; TPF owns retry policy. */
        @WithDefault("15s")
        Duration requestTimeout();
    }
}
