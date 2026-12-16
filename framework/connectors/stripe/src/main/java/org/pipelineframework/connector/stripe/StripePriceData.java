package org.pipelineframework.connector.stripe;

import java.util.Set;

/**
 * Inline ad-hoc price definition ({@code line_items[i][price_data]}) for Stripe Checkout Sessions
 * when pricing is owned in application pricebooks rather than pre-registered Stripe catalog Price IDs.
 */
public record StripePriceData(
    String currency,
    long unitAmountMinor,
    String productName,
    String recurringInterval,
    String taxBehavior,
    String taxCode
) {
    private static final Set<String> VALID_INTERVALS = Set.of("day", "week", "month", "year");
    private static final Set<String> VALID_TAX_BEHAVIORS = Set.of("exclusive", "inclusive", "unspecified");

    public StripePriceData {
        currency = StripeValues.optionalCurrency(StripeValues.requireNonBlank(currency, "currency"));
        if (unitAmountMinor < 0) {
            throw new IllegalArgumentException("unitAmountMinor must not be negative");
        }
        productName = StripeValues.requireNonBlank(productName, "productName");
        recurringInterval = StripeValues.optionalText(recurringInterval);
        if (recurringInterval != null && !VALID_INTERVALS.contains(recurringInterval)) {
            throw new IllegalArgumentException(
                "recurringInterval must be one of " + VALID_INTERVALS + ", got: " + recurringInterval);
        }
        taxBehavior = StripeValues.optionalText(taxBehavior);
        if (taxBehavior != null && !VALID_TAX_BEHAVIORS.contains(taxBehavior)) {
            throw new IllegalArgumentException(
                "taxBehavior must be one of " + VALID_TAX_BEHAVIORS + ", got: " + taxBehavior);
        }
        taxCode = StripeValues.optionalText(taxCode);
    }

    public StripePriceData(String currency, long unitAmountMinor, String productName, String recurringInterval) {
        this(currency, unitAmountMinor, productName, recurringInterval, null, null);
    }
}
