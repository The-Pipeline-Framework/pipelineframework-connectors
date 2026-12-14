package org.pipelineframework.connector.stripe;

import java.time.Instant;

/**
 * Canonical input for {@code stripe.api} Command {@code record.meter.event@1}.
 */
public record StripeRecordMeterEventRequest(
    String eventName,
    String stripeCustomerId,
    String value,
    Instant timestamp
) {
    public StripeRecordMeterEventRequest {
        eventName = StripeValues.requireNonBlank(eventName, "eventName");
        stripeCustomerId = StripeValues.requireNonBlank(stripeCustomerId, "stripeCustomerId");
        value = StripeValues.requireNonBlank(value, "value");
    }
}
