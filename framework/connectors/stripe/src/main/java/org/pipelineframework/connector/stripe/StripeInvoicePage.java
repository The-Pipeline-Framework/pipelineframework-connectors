package org.pipelineframework.connector.stripe;

import java.util.List;

/**
 * Bounded cursor-paginated Stripe Invoices response.
 */
public record StripeInvoicePage(
    List<StripeInvoice> invoices,
    boolean hasMore,
    String nextStartingAfter
) {
    public StripeInvoicePage {
        invoices = invoices == null ? List.of() : List.copyOf(invoices);
        nextStartingAfter = StripeValues.optionalText(nextStartingAfter);
    }
}
