package org.pipelineframework.connector.stripe;

/**
 * Raised when a Stripe webhook fails {@code Stripe-Signature} HMAC-SHA256 or replay-window verification.
 */
public final class StripeWebhookVerificationException extends RuntimeException {
    private final String reasonCode;

    public StripeWebhookVerificationException(String reasonCode, String message) {
        super(StripeValues.scrubSecrets(message));
        this.reasonCode = StripeValues.requireNonBlank(reasonCode, "reasonCode");
    }

    public String reasonCode() {
        return reasonCode;
    }
}
