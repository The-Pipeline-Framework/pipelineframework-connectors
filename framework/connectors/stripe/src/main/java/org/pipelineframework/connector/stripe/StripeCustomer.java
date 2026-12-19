package org.pipelineframework.connector.stripe;

import java.time.Instant;
import java.util.List;

/**
 * Canonical Stripe Customer value. Keeps Stripe wire DTOs strictly inside the connector adapter.
 */
public record StripeCustomer(
    String customerId,
    String email,
    String name,
    String description,
    String currency,
    Instant createdAt,
    boolean livemode,
    List<StripeMetadataEntry> metadata
) {
    public StripeCustomer {
        customerId = StripeValues.requireNonBlank(customerId, "customerId");
        email = StripeValues.optionalText(email);
        name = StripeValues.optionalText(name);
        description = StripeValues.optionalFreeText(description);
        currency = StripeValues.optionalCurrency(currency);
        metadata = StripeValues.immutableMetadata(metadata);
    }
}
