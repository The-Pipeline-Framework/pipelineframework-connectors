package org.pipelineframework.connector.stripe;

import java.time.Instant;
import java.util.List;

/**
 * Canonical Stripe Webhook Event decoded from a verified webhook payload.
 */
public record StripeWebhookEvent(
    String eventId,
    String eventType,
    String eventCategory,
    boolean livemode,
    Instant createdAt,
    String objectId,
    String customerId,
    String subscriptionId,
    String invoiceId,
    String paymentIntentId,
    String chargeId,
    String status,
    long amountMinor,
    String currency,
    List<StripeMetadataEntry> metadata,
    String clientReferenceId,
    int attemptCount,
    long subtotalMinor,
    long taxMinor
) {
    public StripeWebhookEvent {
        eventId = StripeValues.requireNonBlank(eventId, "eventId");
        eventType = StripeValues.requireNonBlank(eventType, "eventType");
        eventCategory = StripeValues.requireNonBlank(eventCategory, "eventCategory");
        objectId = StripeValues.optionalText(objectId);
        customerId = StripeValues.optionalText(customerId);
        subscriptionId = StripeValues.optionalText(subscriptionId);
        invoiceId = StripeValues.optionalText(invoiceId);
        paymentIntentId = StripeValues.optionalText(paymentIntentId);
        chargeId = StripeValues.optionalText(chargeId);
        status = StripeValues.optionalText(status);
        currency = StripeValues.optionalCurrency(currency);
        metadata = StripeValues.immutableMetadata(metadata);
        clientReferenceId = StripeValues.optionalText(clientReferenceId);
        if (attemptCount < 0) {
            throw new IllegalArgumentException("attemptCount must not be negative");
        }
    }

    public StripeWebhookEvent(
        String eventId,
        String eventType,
        String eventCategory,
        boolean livemode,
        Instant createdAt,
        String objectId,
        String customerId,
        String subscriptionId,
        String invoiceId,
        String paymentIntentId,
        String chargeId,
        String status,
        long amountMinor,
        String currency,
        List<StripeMetadataEntry> metadata
    ) {
        this(eventId, eventType, eventCategory, livemode, createdAt, objectId, customerId, subscriptionId,
            invoiceId, paymentIntentId, chargeId, status, amountMinor, currency, metadata, null, 0, 0L, 0L);
    }
}
