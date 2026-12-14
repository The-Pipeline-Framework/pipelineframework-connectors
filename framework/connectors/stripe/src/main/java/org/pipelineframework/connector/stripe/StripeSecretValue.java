package org.pipelineframework.connector.stripe;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Redacted secret wrapper preventing accidental secret leakage in logs, diagnostics, or {@code toString()}.
 */
public final class StripeSecretValue {
    private final String value;

    private StripeSecretValue(String value) {
        this.value = StripeValues.requireNonBlank(value, "Stripe secret");
    }

    public static StripeSecretValue of(String rawSecret) {
        return new StripeSecretValue(rawSecret);
    }

    /** Returns the raw secret material strictly at the authenticated wire boundary. */
    String reveal() {
        return value;
    }

    /** Returns the non-sensitive key mode derived from Stripe key prefix. */
    public String keyMode() {
        return StripeValues.keyModeFromApiKey(value);
    }

    @Override
    public String toString() {
        return "[REDACTED]";
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof StripeSecretValue candidate)) {
            return false;
        }
        return MessageDigest.isEqual(
            value.getBytes(StandardCharsets.UTF_8),
            candidate.value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public int hashCode() {
        return 0;
    }
}
