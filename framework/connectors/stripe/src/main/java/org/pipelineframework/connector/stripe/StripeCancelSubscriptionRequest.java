package org.pipelineframework.connector.stripe;

/**
 * Canonical input for {@code stripe.api} Command {@code cancel.subscription@1}.
 */
public record StripeCancelSubscriptionRequest(
    String subscriptionId,
    boolean cancelAtPeriodEnd,
    boolean prorate
) {
    public StripeCancelSubscriptionRequest {
        subscriptionId = StripeValues.requireNonBlank(subscriptionId, "subscriptionId");
    }
}
