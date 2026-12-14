package org.pipelineframework.connector.stripe;

import java.time.Instant;
import java.util.List;

/**
 * Canonical Stripe Subscription value.
 */
public record StripeSubscription(
    String subscriptionId,
    String customerId,
    String status,
    boolean cancelAtPeriodEnd,
    Instant currentPeriodStart,
    Instant currentPeriodEnd,
    Instant canceledAt,
    String latestInvoiceId,
    List<StripeSubscriptionItem> items,
    boolean livemode,
    List<StripeMetadataEntry> metadata
) {
    public StripeSubscription {
        subscriptionId = StripeValues.requireNonBlank(subscriptionId, "subscriptionId");
        customerId = StripeValues.optionalText(customerId);
        status = StripeValues.optionalText(status);
        latestInvoiceId = StripeValues.optionalText(latestInvoiceId);
        items = items == null ? List.of() : List.copyOf(items);
        metadata = StripeValues.immutableMetadata(metadata);
    }
}
