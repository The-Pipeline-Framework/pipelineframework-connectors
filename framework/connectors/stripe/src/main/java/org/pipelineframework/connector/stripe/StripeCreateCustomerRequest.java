package org.pipelineframework.connector.stripe;

import java.util.List;

/**
 * Canonical input for {@code stripe.api} Command {@code create.customer@1}.
 */
public record StripeCreateCustomerRequest(
    String email,
    String name,
    String description,
    List<StripeMetadataEntry> metadata
) {
    public StripeCreateCustomerRequest {
        email = StripeValues.optionalText(email);
        name = StripeValues.optionalText(name);
        description = StripeValues.optionalFreeText(description);
        metadata = StripeValues.immutableMetadata(metadata);
    }
}
