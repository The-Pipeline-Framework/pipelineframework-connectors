package org.pipelineframework.connector.stripe;

/**
 * Canonical input for {@code stripe.api} Command {@code create.billing.portal.session@1}.
 */
public record StripeCreateBillingPortalSessionRequest(
    String customerId,
    String returnUrl,
    String configurationId
) {
    public StripeCreateBillingPortalSessionRequest {
        customerId = StripeValues.requireNonBlank(customerId, "customerId");
        returnUrl = StripeValues.optionalText(returnUrl);
        configurationId = StripeValues.optionalText(configurationId);
    }
}
