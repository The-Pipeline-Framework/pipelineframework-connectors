package org.pipelineframework.connector.stripe;

/**
 * Canonical input for {@code stripe.api} Command {@code finalize.invoice@1}.
 */
public record StripeFinalizeInvoiceRequest(
    String invoiceId,
    boolean autoAdvance
) {
    public StripeFinalizeInvoiceRequest {
        invoiceId = StripeValues.requireNonBlank(invoiceId, "invoiceId");
    }
}
