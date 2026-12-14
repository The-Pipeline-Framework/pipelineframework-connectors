package org.pipelineframework.connector.stripe;

import java.time.Instant;
import java.util.List;

/**
 * Canonical Stripe Refund value with exact int64 minor currency units.
 */
public record StripeRefund(
    String refundId,
    String paymentIntentId,
    String chargeId,
    long amountMinor,
    String currency,
    String status,
    String reason,
    Instant createdAt,
    List<StripeMetadataEntry> metadata
) {
    public StripeRefund {
        refundId = StripeValues.requireNonBlank(refundId, "refundId");
        paymentIntentId = StripeValues.optionalText(paymentIntentId);
        chargeId = StripeValues.optionalText(chargeId);
        currency = StripeValues.optionalCurrency(currency);
        status = StripeValues.optionalText(status);
        reason = StripeValues.optionalText(reason);
        metadata = StripeValues.immutableMetadata(metadata);
    }
}
