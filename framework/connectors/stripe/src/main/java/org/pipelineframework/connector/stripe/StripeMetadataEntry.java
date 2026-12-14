package org.pipelineframework.connector.stripe;

import java.util.Objects;

/**
 * Immutable canonical metadata key-value entry attached to Stripe resources.
 */
public record StripeMetadataEntry(String key, String value) {
    public StripeMetadataEntry {
        key = StripeValues.requireNonBlank(key, "metadata key");
        value = Objects.requireNonNull(value, "metadata value must not be null");
    }
}
