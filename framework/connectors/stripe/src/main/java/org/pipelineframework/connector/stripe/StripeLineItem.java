package org.pipelineframework.connector.stripe;

/**
 * Canonical price-and-quantity line item for Stripe Checkout Sessions and Subscriptions.
 */
public record StripeLineItem(String priceId, long quantity) {
    public StripeLineItem {
        priceId = StripeValues.requireNonBlank(priceId, "priceId");
        if (quantity < 1) {
            throw new IllegalArgumentException("quantity must be positive");
        }
    }
}
