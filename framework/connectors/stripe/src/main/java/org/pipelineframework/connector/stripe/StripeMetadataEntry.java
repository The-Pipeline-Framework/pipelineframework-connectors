package org.pipelineframework.connector.stripe;

import java.util.Objects;

/**
 * Immutable canonical metadata key-value entry attached to Stripe resources.
 * Preserves exact key spacing without trimming (Stripe metadata keys permit spaces).
 */
public record StripeMetadataEntry(String key, String value) {
    public StripeMetadataEntry {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("metadata key must not be blank");
        }
        StripeValues.rejectControlChars(key, "metadata key");
        value = Objects.requireNonNull(value, "metadata value must not be null");
    }
}
