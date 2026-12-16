package org.pipelineframework.connector.stripe;

import java.util.List;

/**
 * Canonical input for {@code stripe.api} Command {@code create.invoice@1}.
 */
public record StripeCreateInvoiceRequest(
    String customerId,
    String subscriptionId,
    String collectionMethod,
    int daysUntilDue,
    String description,
    boolean autoAdvance,
    List<StripeMetadataEntry> metadata,
    boolean automaticTax
) {
    public StripeCreateInvoiceRequest {
        customerId = StripeValues.requireNonBlank(customerId, "customerId");
        subscriptionId = StripeValues.optionalText(subscriptionId);
        collectionMethod = StripeValues.optionalText(collectionMethod);
        if (daysUntilDue < 0) {
            throw new IllegalArgumentException("daysUntilDue must not be negative");
        }
        description = StripeValues.optionalFreeText(description);
        metadata = StripeValues.immutableMetadata(metadata);
    }

    public StripeCreateInvoiceRequest(
        String customerId,
        String subscriptionId,
        String collectionMethod,
        int daysUntilDue,
        String description,
        boolean autoAdvance,
        List<StripeMetadataEntry> metadata
    ) {
        this(customerId, subscriptionId, collectionMethod, daysUntilDue, description, autoAdvance, metadata, false);
    }
}
