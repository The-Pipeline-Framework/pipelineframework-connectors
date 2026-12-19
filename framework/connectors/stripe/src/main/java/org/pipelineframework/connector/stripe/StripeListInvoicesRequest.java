package org.pipelineframework.connector.stripe;

/**
 * Canonical input for {@code stripe.api} Query {@code list.invoices@1}.
 */
public record StripeListInvoicesRequest(
    String customerId,
    String subscriptionId,
    String status,
    int limit,
    String startingAfter
) {
    public static final int DEFAULT_LIMIT = 25;
    public static final int MAX_LIMIT = 100;

    public StripeListInvoicesRequest {
        customerId = StripeValues.optionalText(customerId);
        subscriptionId = StripeValues.optionalText(subscriptionId);
        status = StripeValues.optionalText(status);
        if (limit == 0) {
            limit = DEFAULT_LIMIT;
        }
        if (limit < 1 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("limit must be between 1 and " + MAX_LIMIT);
        }
        startingAfter = StripeValues.optionalText(startingAfter);
    }
}
