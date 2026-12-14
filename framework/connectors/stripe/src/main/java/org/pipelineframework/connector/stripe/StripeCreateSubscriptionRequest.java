package org.pipelineframework.connector.stripe;

import java.util.List;

/**
 * Canonical input for {@code stripe.api} Command {@code create.subscription@1}.
 */
public record StripeCreateSubscriptionRequest(
    String customerId,
    List<StripeLineItem> items,
    String collectionMethod,
    int daysUntilDue,
    List<StripeMetadataEntry> metadata
) {
    public StripeCreateSubscriptionRequest {
        customerId = StripeValues.requireNonBlank(customerId, "customerId");
        items = items == null ? List.of() : List.copyOf(items);
        if (items.isEmpty()) {
            throw new IllegalArgumentException("items must not be empty");
        }
        collectionMethod = StripeValues.optionalText(collectionMethod);
        if (daysUntilDue < 0) {
            throw new IllegalArgumentException("daysUntilDue must not be negative");
        }
        metadata = StripeValues.immutableMetadata(metadata);
    }
}
