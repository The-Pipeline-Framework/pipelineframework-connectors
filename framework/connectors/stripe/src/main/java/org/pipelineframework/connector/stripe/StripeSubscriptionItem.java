package org.pipelineframework.connector.stripe;

/**
 * Canonical subscription item returned by Stripe.
 */
public record StripeSubscriptionItem(String itemId, String priceId, long quantity) {
    public StripeSubscriptionItem {
        itemId = StripeValues.requireNonBlank(itemId, "itemId");
        priceId = StripeValues.optionalText(priceId);
        if (quantity < 0) {
            throw new IllegalArgumentException("quantity must not be negative");
        }
    }
}
