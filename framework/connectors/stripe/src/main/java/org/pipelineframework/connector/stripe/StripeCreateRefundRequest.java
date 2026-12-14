package org.pipelineframework.connector.stripe;

import java.util.List;

/**
 * Canonical input for {@code stripe.api} Command {@code create.refund@1}.
 */
public record StripeCreateRefundRequest(
    String paymentIntentId,
    String chargeId,
    long amountMinor,
    String reason,
    List<StripeMetadataEntry> metadata
) {
    public StripeCreateRefundRequest {
        paymentIntentId = StripeValues.optionalText(paymentIntentId);
        chargeId = StripeValues.optionalText(chargeId);
        if (paymentIntentId == null && chargeId == null) {
            throw new IllegalArgumentException("either paymentIntentId or chargeId must be provided");
        }
        if (amountMinor < 0) {
            throw new IllegalArgumentException("amountMinor must not be negative (use 0 for full refund)");
        }
        reason = StripeValues.optionalText(reason);
        metadata = StripeValues.immutableMetadata(metadata);
    }
}
