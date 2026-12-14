package org.pipelineframework.connector.stripe;

import java.util.List;
import java.util.Set;

/**
 * Canonical input for {@code stripe.api} Command {@code create.checkout.session@1}.
 */
public record StripeCreateCheckoutSessionRequest(
    String mode,
    String customerId,
    String customerEmail,
    List<StripeLineItem> lineItems,
    String currency,
    String successUrl,
    String cancelUrl,
    String clientReferenceId,
    List<StripeMetadataEntry> metadata
) {
    private static final Set<String> VALID_MODES = Set.of("payment", "subscription", "setup");

    public StripeCreateCheckoutSessionRequest {
        mode = StripeValues.requireNonBlank(mode, "mode");
        if (!VALID_MODES.contains(mode)) {
            throw new IllegalArgumentException("mode must be one of " + VALID_MODES + ", got: " + mode);
        }
        customerId = StripeValues.optionalText(customerId);
        customerEmail = StripeValues.optionalText(customerEmail);
        lineItems = lineItems == null ? List.of() : List.copyOf(lineItems);
        currency = StripeValues.optionalCurrency(currency);
        if ("setup".equals(mode)) {
            if (currency == null) {
                throw new IllegalArgumentException("currency is required for checkout setup mode");
            }
        } else if (lineItems.isEmpty()) {
            throw new IllegalArgumentException("lineItems must not be empty for checkout mode: " + mode);
        }
        successUrl = StripeValues.requireNonBlank(successUrl, "successUrl");
        cancelUrl = StripeValues.optionalText(cancelUrl);
        clientReferenceId = StripeValues.optionalText(clientReferenceId);
        metadata = StripeValues.immutableMetadata(metadata);
    }

    public StripeCreateCheckoutSessionRequest(
        String mode,
        String customerId,
        String customerEmail,
        List<StripeLineItem> lineItems,
        String successUrl,
        String cancelUrl,
        String clientReferenceId,
        List<StripeMetadataEntry> metadata
    ) {
        this(mode, customerId, customerEmail, lineItems, null, successUrl, cancelUrl, clientReferenceId, metadata);
    }
}
