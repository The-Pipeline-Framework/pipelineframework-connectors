package org.pipelineframework.connector.stripe;

import java.util.List;

/**
 * Bounded cursor-paginated Stripe Subscriptions response.
 */
public record StripeSubscriptionPage(
    List<StripeSubscription> subscriptions,
    boolean hasMore,
    String nextStartingAfter
) {
    public StripeSubscriptionPage {
        subscriptions = subscriptions == null ? List.of() : List.copyOf(subscriptions);
        nextStartingAfter = StripeValues.optionalText(nextStartingAfter);
    }
}
