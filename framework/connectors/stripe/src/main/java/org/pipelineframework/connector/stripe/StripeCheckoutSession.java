package org.pipelineframework.connector.stripe;

import java.time.Instant;
import java.util.List;

/**
 * Canonical Stripe Checkout Session value with exact int64 minor currency units,
 * including pre-tax subtotal and collected tax for net-of-tax margin accounting.
 */
public record StripeCheckoutSession(
    String sessionId,
    String url,
    String status,
    String paymentStatus,
    String mode,
    String customerId,
    String subscriptionId,
    String paymentIntentId,
    long amountTotalMinor,
    String currency,
    Instant expiresAt,
    boolean livemode,
    List<StripeMetadataEntry> metadata,
    long amountSubtotalMinor,
    long amountTaxMinor
) {
    public StripeCheckoutSession {
        sessionId = StripeValues.requireNonBlank(sessionId, "sessionId");
        url = StripeValues.optionalText(url);
        status = StripeValues.optionalText(status);
        paymentStatus = StripeValues.optionalText(paymentStatus);
        mode = StripeValues.optionalText(mode);
        customerId = StripeValues.optionalText(customerId);
        subscriptionId = StripeValues.optionalText(subscriptionId);
        paymentIntentId = StripeValues.optionalText(paymentIntentId);
        currency = StripeValues.optionalCurrency(currency);
        metadata = StripeValues.immutableMetadata(metadata);
    }

    public StripeCheckoutSession(
        String sessionId,
        String url,
        String status,
        String paymentStatus,
        String mode,
        String customerId,
        String subscriptionId,
        String paymentIntentId,
        long amountTotalMinor,
        String currency,
        Instant expiresAt,
        boolean livemode,
        List<StripeMetadataEntry> metadata
    ) {
        this(sessionId, url, status, paymentStatus, mode, customerId, subscriptionId, paymentIntentId,
            amountTotalMinor, currency, expiresAt, livemode, metadata, 0L, 0L);
    }
}
