package org.pipelineframework.connector.stripe;

/**
 * Canonical input for {@code stripe.api} Query {@code get.invoice@1}.
 */
public record StripeInvoiceLookup(String invoiceId) {
    public StripeInvoiceLookup {
        invoiceId = StripeValues.requireNonBlank(invoiceId, "invoiceId");
    }
}
