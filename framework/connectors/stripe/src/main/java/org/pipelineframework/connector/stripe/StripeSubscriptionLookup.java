package org.pipelineframework.connector.stripe;

/**
 * Canonical input for {@code stripe.api} Query {@code get.subscription@1}.
 */
public record StripeSubscriptionLookup(String subscriptionId) {
    public StripeSubscriptionLookup {
        subscriptionId = StripeValues.requireNonBlank(subscriptionId, "subscriptionId");
    }
}
