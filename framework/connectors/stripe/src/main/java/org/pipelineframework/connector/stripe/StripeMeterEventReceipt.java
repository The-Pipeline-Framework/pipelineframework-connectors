package org.pipelineframework.connector.stripe;

import java.time.Instant;

/**
 * Canonical acknowledgement receipt returned by Stripe Billing Meter Events.
 */
public record StripeMeterEventReceipt(
    String identifier,
    String eventName,
    String stripeCustomerId,
    Instant timestamp,
    boolean livemode
) {
    public StripeMeterEventReceipt {
        identifier = StripeValues.requireNonBlank(identifier, "identifier");
        eventName = StripeValues.requireNonBlank(eventName, "eventName");
        stripeCustomerId = StripeValues.optionalText(stripeCustomerId);
    }
}
