package org.pipelineframework.connector.stripe;

import java.util.Objects;

/**
 * Canonical price-and-quantity line item for Stripe Checkout Sessions and Subscriptions.
 * Exactly one of {@code priceId} (catalog Stripe Price ID) or {@code priceData} (inline ad-hoc
 * Checkout {@code price_data}) must be provided.
 */
public record StripeLineItem(String priceId, long quantity, StripePriceData priceData) {
    public StripeLineItem {
        priceId = StripeValues.optionalText(priceId);
        if (quantity < 1) {
            throw new IllegalArgumentException("quantity must be positive");
        }
        if ((priceId == null) == (priceData == null)) {
            throw new IllegalArgumentException("Exactly one of priceId or priceData must be provided");
        }
    }

    public StripeLineItem(String priceId, long quantity) {
        this(StripeValues.requireNonBlank(priceId, "priceId"), quantity, null);
    }

    public static StripeLineItem ofPriceData(StripePriceData priceData, long quantity) {
        return new StripeLineItem(null, quantity, Objects.requireNonNull(priceData, "priceData must not be null"));
    }
}
