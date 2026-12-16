package org.pipelineframework.connector.stripe;

import java.util.List;
import java.util.Set;

/**
 * Canonical input for {@code stripe.api} Command {@code create.checkout.session@1}.
 * Supports catalog {@code priceId} and inline {@code price_data} line items as well as Stripe Tax
 * ({@code automatic_tax[enabled]}, {@code tax_id_collection[enabled]}, and {@code customer_update}).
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
    List<StripeMetadataEntry> metadata,
    boolean automaticTax,
    boolean taxIdCollection,
    String customerUpdateAddress,
    String customerUpdateName
) {
    private static final Set<String> VALID_MODES = Set.of("payment", "subscription", "setup");
    private static final Set<String> VALID_CUSTOMER_UPDATE = Set.of("auto", "never");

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
        boolean hasCatalogPrice = false;
        boolean hasRecurringInlinePrice = false;
        for (StripeLineItem item : lineItems) {
            if (item == null) {
                throw new IllegalArgumentException("lineItems must not contain null");
            }
            if (item.priceId() != null) {
                hasCatalogPrice = true;
            } else if (item.priceData() != null && item.priceData().recurringInterval() != null) {
                hasRecurringInlinePrice = true;
            }
        }
        if ("subscription".equals(mode) && !hasCatalogPrice && !hasRecurringInlinePrice) {
            throw new IllegalArgumentException(
                "subscription checkout mode requires at least one recurring line item");
        }
        successUrl = StripeValues.requireNonBlank(successUrl, "successUrl");
        cancelUrl = StripeValues.optionalText(cancelUrl);
        clientReferenceId = StripeValues.optionalText(clientReferenceId);
        metadata = StripeValues.immutableMetadata(metadata);
        customerUpdateAddress = validateCustomerUpdate(customerUpdateAddress, "customerUpdateAddress", customerId);
        customerUpdateName = validateCustomerUpdate(customerUpdateName, "customerUpdateName", customerId);
    }

    public StripeCreateCheckoutSessionRequest(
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
        this(mode, customerId, customerEmail, lineItems, currency, successUrl, cancelUrl, clientReferenceId, metadata,
            false, false, null, null);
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
        this(mode, customerId, customerEmail, lineItems, null, successUrl, cancelUrl, clientReferenceId, metadata,
            false, false, null, null);
    }

    private static String validateCustomerUpdate(String value, String field, String customerId) {
        String normalized = StripeValues.optionalText(value);
        if (normalized == null) {
            return null;
        }
        if (!VALID_CUSTOMER_UPDATE.contains(normalized)) {
            throw new IllegalArgumentException(
                field + " must be one of " + VALID_CUSTOMER_UPDATE + ", got: " + normalized);
        }
        if (customerId == null) {
            throw new IllegalArgumentException(field + " requires customerId to be set");
        }
        return normalized;
    }
}
