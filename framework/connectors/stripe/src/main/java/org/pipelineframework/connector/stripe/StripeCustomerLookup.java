package org.pipelineframework.connector.stripe;

/**
 * Canonical input for {@code stripe.api} Query {@code get.customer@1}.
 */
public record StripeCustomerLookup(String customerId) {
    public StripeCustomerLookup {
        customerId = StripeValues.requireNonBlank(customerId, "customerId");
    }
}
