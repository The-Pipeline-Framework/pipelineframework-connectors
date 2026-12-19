package org.pipelineframework.connector.stripe;

import java.time.Instant;

/**
 * Canonical subscription item returned by Stripe, including item-level billing periods
 * introduced in Stripe API 2025-03-31 (Basil) and later.
 */
public record StripeSubscriptionItem(
    String itemId,
    String priceId,
    long quantity,
    Instant currentPeriodStart,
    Instant currentPeriodEnd
) {
    public StripeSubscriptionItem {
        itemId = StripeValues.requireNonBlank(itemId, "itemId");
        priceId = StripeValues.optionalText(priceId);
        if (quantity < 0) {
            throw new IllegalArgumentException("quantity must not be negative");
        }
    }

    public StripeSubscriptionItem(String itemId, String priceId, long quantity) {
        this(itemId, priceId, quantity, null, null);
    }
}
