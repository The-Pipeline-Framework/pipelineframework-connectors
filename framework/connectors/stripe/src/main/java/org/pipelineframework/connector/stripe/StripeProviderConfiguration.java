package org.pipelineframework.connector.stripe;

import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.connector.ConnectionRef;

/**
 * Deployment-owned non-secret configuration for the {@code stripe.api} Connector provider.
 * Secrets ({@code apiKey}, {@code webhookSigningSecret}) are resolved exclusively at runtime via
 * {@link AuthenticatedStripeConnection} / MicroProfile Config. {@code accountId} is an optional
 * non-secret own-account identifier ({@code acct_...}) used strictly for recovery target identity
 * (Stripe Connect {@code Stripe-Account} proxying is out of scope for v1).
 */
public record StripeProviderConfiguration(
    ConnectionRef connection,
    Optional<String> baseUrl,
    Optional<String> stripeVersion,
    Optional<String> accountId,
    Optional<Integer> webhookToleranceSeconds
) {
    public StripeProviderConfiguration {
        connection = Objects.requireNonNull(connection, "Stripe connection reference must not be null");
        baseUrl = Objects.requireNonNull(baseUrl, "Stripe baseUrl must not be null")
            .map(value -> StripeValues.requireNonBlank(value, "baseUrl"));
        stripeVersion = Objects.requireNonNull(stripeVersion, "Stripe stripeVersion must not be null")
            .map(value -> StripeValues.requireNonBlank(value, "stripeVersion"));
        accountId = Objects.requireNonNull(accountId, "Stripe accountId must not be null")
            .map(value -> StripeValues.requireNonBlank(value, "accountId"));
        webhookToleranceSeconds = Objects.requireNonNull(
            webhookToleranceSeconds, "Stripe webhookToleranceSeconds must not be null");
        webhookToleranceSeconds.ifPresent(seconds -> {
            if (seconds < 1 || seconds > 86_400) {
                throw new IllegalArgumentException("webhookToleranceSeconds must be between 1 and 86400");
            }
        });
    }

    public StripeProviderConfiguration(ConnectionRef connection) {
        this(connection, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }
}
