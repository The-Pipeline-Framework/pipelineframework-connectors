package org.pipelineframework.connector.stripe;

import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ConnectionResolutionException;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ResolvedConnection;

/**
 * MicroProfile Config backed {@link ConnectionResolver} for {@link AuthenticatedStripeConnection}.
 *
 * <p>Resolves named connection properties compatible with TPF Cloud {@code /tpf/app-secrets/...}
 * and {@code /tpf/app-config/...} runtime hydration:
 * <ul>
 *   <li>{@code pipeline.stripe.<connection>.api-key} (fallback: {@code stripe.api.key}, {@code STRIPE_SECRET_KEY})</li>
 *   <li>{@code pipeline.stripe.<connection>.webhook-signing-secret} (fallback: {@code stripe.webhook.signing.secret}, {@code STRIPE_WEBHOOK_SECRET})</li>
 *   <li>{@code pipeline.stripe.<connection>.api-base} (default: {@code https://api.stripe.com})</li>
 *   <li>{@code pipeline.stripe.<connection>.stripe-version}</li>
 *   <li>{@code pipeline.stripe.<connection>.account-id}</li>
 * </ul>
 */
public final class StripeConfigConnectionResolver implements ConnectionResolver {
    private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);

    private final Config config;
    private final HttpClient httpClient;

    public StripeConfigConnectionResolver() {
        this(ConfigProvider.getConfig(), defaultHttpClient());
    }

    public StripeConfigConnectionResolver(Config config, HttpClient httpClient) {
        this.config = Objects.requireNonNull(config, "MicroProfile Config must not be null");
        this.httpClient = Objects.requireNonNull(httpClient, "HttpClient must not be null");
        if (httpClient.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new IllegalArgumentException("Stripe HttpClient must use Redirect.NEVER");
        }
    }

    public static HttpClient defaultHttpClient() {
        return HttpClient.newBuilder()
            .followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(DEFAULT_CONNECT_TIMEOUT)
            .build();
    }

    @Override
    @SuppressWarnings("unchecked")
    public <C extends ResolvedConnection> CompletionStage<C> resolve(ConnectionResolutionRequest<C> request) {
        Objects.requireNonNull(request, "connection resolution request must not be null");
        if (!AuthenticatedStripeConnection.class.equals(request.connectionType())) {
            return CompletableFuture.failedStage(new ConnectionResolutionException(
                "Unsupported connection type for StripeConfigConnectionResolver: "
                    + request.connectionType().getName()));
        }
        try {
            AuthenticatedStripeConnection connection = resolveFromConfig(request.reference(), Optional.empty());
            return CompletableFuture.completedFuture((C) connection);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedStage(failure);
        }
    }

    /**
     * Resolves an {@link AuthenticatedStripeConnection} directly from MicroProfile Config for the
     * given logical {@link ConnectionRef}, merging non-secret provider configuration defaults.
     */
    public AuthenticatedStripeConnection resolveFromConfig(
        ConnectionRef connectionRef,
        Optional<StripeProviderConfiguration> providerConfig
    ) {
        Objects.requireNonNull(connectionRef, "connectionRef must not be null");
        String prefix = "pipeline.stripe." + connectionRef.value() + ".";

        String rawApiKey = firstValue(
            prefix + "api-key",
            prefix + "api.key",
            "stripe.api-key",
            "stripe.api.key",
            "STRIPE_SECRET_KEY")
            .orElseThrow(() -> new ConnectionResolutionException(
                "Stripe API key is not configured for connection '" + connectionRef.value()
                    + "' (expected property '" + prefix + "api-key' or 'STRIPE_SECRET_KEY')"));

        Optional<StripeSecretValue> webhookSecret = firstValue(
            prefix + "webhook-signing-secret",
            prefix + "webhook.signing.secret",
            "stripe.webhook-signing-secret",
            "stripe.webhook.signing.secret",
            "STRIPE_WEBHOOK_SECRET")
            .map(StripeSecretValue::of);

        String baseUrlText = firstValue(prefix + "api-base", prefix + "base-url", "stripe.api-base")
            .or(() -> providerConfig.flatMap(StripeProviderConfiguration::baseUrl))
            .orElse(AuthenticatedStripeConnection.DEFAULT_BASE_URI.toString());

        Optional<String> stripeVersion = firstValue(prefix + "stripe-version", "stripe.stripe-version")
            .or(() -> providerConfig.flatMap(StripeProviderConfiguration::stripeVersion));

        Optional<String> accountId = firstValue(prefix + "account-id", "stripe.account-id")
            .or(() -> providerConfig.flatMap(StripeProviderConfiguration::accountId));

        return AuthenticatedStripeConnection.of(
            httpClient,
            StripeSecretValue.of(rawApiKey),
            webhookSecret,
            URI.create(baseUrlText),
            stripeVersion,
            accountId);
    }

    private Optional<String> firstValue(String... keys) {
        for (String key : keys) {
            Optional<String> value = config.getOptionalValue(key, String.class)
                .map(String::trim)
                .filter(s -> !s.isEmpty());
            if (value.isPresent()) {
                return value;
            }
        }
        return Optional.empty();
    }
}
