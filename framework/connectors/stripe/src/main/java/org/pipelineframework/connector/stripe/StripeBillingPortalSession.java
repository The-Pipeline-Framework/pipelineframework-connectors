package org.pipelineframework.connector.stripe;

import java.time.Instant;

/**
 * Canonical Stripe Billing Portal Session value.
 */
public record StripeBillingPortalSession(
    String sessionId,
    String url,
    String customerId,
    String returnUrl,
    Instant createdAt,
    boolean livemode
) {
    public StripeBillingPortalSession {
        sessionId = StripeValues.requireNonBlank(sessionId, "sessionId");
        url = StripeValues.requireNonBlank(url, "url");
        customerId = StripeValues.optionalText(customerId);
        returnUrl = StripeValues.optionalText(returnUrl);
    }
}
