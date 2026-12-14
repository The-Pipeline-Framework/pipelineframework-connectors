package org.pipelineframework.connector.stripe;

import java.time.Instant;
import java.util.List;

/**
 * Canonical Stripe Invoice value with exact int64 minor currency units.
 */
public record StripeInvoice(
    String invoiceId,
    String customerId,
    String subscriptionId,
    String status,
    String number,
    String hostedInvoiceUrl,
    String invoicePdfUrl,
    long amountDueMinor,
    long amountPaidMinor,
    long amountRemainingMinor,
    String currency,
    Instant createdAt,
    boolean livemode,
    List<StripeMetadataEntry> metadata
) {
    public StripeInvoice {
        invoiceId = StripeValues.requireNonBlank(invoiceId, "invoiceId");
        customerId = StripeValues.optionalText(customerId);
        subscriptionId = StripeValues.optionalText(subscriptionId);
        status = StripeValues.optionalText(status);
        number = StripeValues.optionalText(number);
        hostedInvoiceUrl = StripeValues.optionalText(hostedInvoiceUrl);
        invoicePdfUrl = StripeValues.optionalText(invoicePdfUrl);
        currency = StripeValues.optionalCurrency(currency);
        metadata = StripeValues.immutableMetadata(metadata);
    }
}
