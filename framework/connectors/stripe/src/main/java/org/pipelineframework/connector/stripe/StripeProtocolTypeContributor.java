package org.pipelineframework.connector.stripe;

import java.util.Collection;
import java.util.List;

import org.pipelineframework.config.template.PipelineFieldNullability;
import org.pipelineframework.config.template.PipelineFieldPresence;
import org.pipelineframework.config.template.PipelineTemplateTypeDefinition;
import org.pipelineframework.config.template.PipelineTemplateTypeReference;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.protocol.ProtocolTypeContributor;
import org.pipelineframework.protocol.ProtocolTypeDescriptor;
import org.pipelineframework.protocol.ProtocolTypeIdentity;

/**
 * Canonical Stripe protocol vocabulary contributed to TPF pipelines under {@code tpf.stripe}.
 */
public final class StripeProtocolTypeContributor implements ProtocolTypeContributor {
    public static final ConnectorProviderId OWNER = ConnectorProviderId.of("tpf.stripe");

    public static final ProtocolTypeIdentity METADATA_ENTRY = id("StripeMetadataEntry");
    public static final ProtocolTypeIdentity PRICE_DATA = id("StripePriceData");
    public static final ProtocolTypeIdentity LINE_ITEM = id("StripeLineItem");
    public static final ProtocolTypeIdentity SUBSCRIPTION_ITEM = id("StripeSubscriptionItem");

    public static final ProtocolTypeIdentity CUSTOMER = id("StripeCustomer");
    public static final ProtocolTypeIdentity CHECKOUT_SESSION = id("StripeCheckoutSession");
    public static final ProtocolTypeIdentity BILLING_PORTAL_SESSION = id("StripeBillingPortalSession");
    public static final ProtocolTypeIdentity SUBSCRIPTION = id("StripeSubscription");
    public static final ProtocolTypeIdentity SUBSCRIPTION_PAGE = id("StripeSubscriptionPage");
    public static final ProtocolTypeIdentity INVOICE = id("StripeInvoice");
    public static final ProtocolTypeIdentity INVOICE_PAGE = id("StripeInvoicePage");
    public static final ProtocolTypeIdentity METER_EVENT_RECEIPT = id("StripeMeterEventReceipt");
    public static final ProtocolTypeIdentity REFUND = id("StripeRefund");
    public static final ProtocolTypeIdentity WEBHOOK_EVENT = id("StripeWebhookEvent");

    public static final ProtocolTypeIdentity CREATE_CUSTOMER_REQUEST = id("StripeCreateCustomerRequest");
    public static final ProtocolTypeIdentity CREATE_CHECKOUT_SESSION_REQUEST = id("StripeCreateCheckoutSessionRequest");
    public static final ProtocolTypeIdentity CREATE_BILLING_PORTAL_SESSION_REQUEST =
        id("StripeCreateBillingPortalSessionRequest");
    public static final ProtocolTypeIdentity CREATE_SUBSCRIPTION_REQUEST = id("StripeCreateSubscriptionRequest");
    public static final ProtocolTypeIdentity CANCEL_SUBSCRIPTION_REQUEST = id("StripeCancelSubscriptionRequest");
    public static final ProtocolTypeIdentity RECORD_METER_EVENT_REQUEST = id("StripeRecordMeterEventRequest");
    public static final ProtocolTypeIdentity CREATE_INVOICE_REQUEST = id("StripeCreateInvoiceRequest");
    public static final ProtocolTypeIdentity FINALIZE_INVOICE_REQUEST = id("StripeFinalizeInvoiceRequest");
    public static final ProtocolTypeIdentity CREATE_REFUND_REQUEST = id("StripeCreateRefundRequest");

    public static final ProtocolTypeIdentity CUSTOMER_LOOKUP = id("StripeCustomerLookup");
    public static final ProtocolTypeIdentity SUBSCRIPTION_LOOKUP = id("StripeSubscriptionLookup");
    public static final ProtocolTypeIdentity LIST_SUBSCRIPTIONS_REQUEST = id("StripeListSubscriptionsRequest");
    public static final ProtocolTypeIdentity INVOICE_LOOKUP = id("StripeInvoiceLookup");
    public static final ProtocolTypeIdentity LIST_INVOICES_REQUEST = id("StripeListInvoicesRequest");

    @Override
    public Collection<ProtocolTypeDescriptor> protocolTypes() {
        var string = scalar("string");
        var bool = scalar("bool");
        var int32 = scalar("int32");
        var int64 = scalar("int64");
        var timestamp = scalar("timestamp");

        var metadataEntry = contributed(METADATA_ENTRY);
        var priceData = contributed(PRICE_DATA);
        var lineItem = contributed(LINE_ITEM);
        var subscriptionItem = contributed(SUBSCRIPTION_ITEM);
        var subscription = contributed(SUBSCRIPTION);
        var invoice = contributed(INVOICE);

        return List.of(
            record(METADATA_ENTRY, List.of(req("key", string), req("value", string))),
            record(PRICE_DATA, List.of(
                req("currency", string), req("unitAmountMinor", int64), req("productName", string),
                opt("recurringInterval", string), opt("taxBehavior", string), opt("taxCode", string))),
            record(LINE_ITEM, List.of(
                opt("priceId", string), req("quantity", int64), opt("priceData", priceData))),
            record(SUBSCRIPTION_ITEM, List.of(
                req("itemId", string), opt("priceId", string), req("quantity", int64),
                opt("currentPeriodStart", timestamp), opt("currentPeriodEnd", timestamp))),

            record(CUSTOMER, List.of(
                req("customerId", string), opt("email", string), opt("name", string), opt("description", string),
                opt("currency", string), opt("createdAt", timestamp), req("livemode", bool),
                rep("metadata", metadataEntry))),

            record(CHECKOUT_SESSION, List.of(
                req("sessionId", string), opt("url", string), opt("status", string), opt("paymentStatus", string),
                opt("mode", string), opt("customerId", string), opt("subscriptionId", string),
                opt("paymentIntentId", string), req("amountTotalMinor", int64), opt("currency", string),
                opt("expiresAt", timestamp), req("livemode", bool), rep("metadata", metadataEntry),
                req("amountSubtotalMinor", int64), req("amountTaxMinor", int64))),

            record(BILLING_PORTAL_SESSION, List.of(
                req("sessionId", string), req("url", string), opt("customerId", string), opt("returnUrl", string),
                opt("createdAt", timestamp), req("livemode", bool))),

            record(SUBSCRIPTION, List.of(
                req("subscriptionId", string), opt("customerId", string), opt("status", string),
                req("cancelAtPeriodEnd", bool), opt("currentPeriodStart", timestamp), opt("currentPeriodEnd", timestamp),
                opt("canceledAt", timestamp), opt("latestInvoiceId", string), rep("items", subscriptionItem),
                req("livemode", bool), rep("metadata", metadataEntry))),

            record(SUBSCRIPTION_PAGE, List.of(
                rep("subscriptions", subscription), req("hasMore", bool), opt("nextStartingAfter", string))),

            record(INVOICE, List.of(
                req("invoiceId", string), opt("customerId", string), opt("subscriptionId", string),
                opt("status", string), opt("number", string), opt("hostedInvoiceUrl", string),
                opt("invoicePdfUrl", string), req("amountDueMinor", int64), req("amountPaidMinor", int64),
                req("amountRemainingMinor", int64), opt("currency", string), opt("createdAt", timestamp),
                req("livemode", bool), rep("metadata", metadataEntry),
                req("subtotalMinor", int64), req("taxMinor", int64))),

            record(INVOICE_PAGE, List.of(
                rep("invoices", invoice), req("hasMore", bool), opt("nextStartingAfter", string))),

            record(METER_EVENT_RECEIPT, List.of(
                req("identifier", string), req("eventName", string), opt("stripeCustomerId", string),
                opt("timestamp", timestamp), req("livemode", bool))),

            record(REFUND, List.of(
                req("refundId", string), opt("paymentIntentId", string), opt("chargeId", string),
                req("amountMinor", int64), opt("currency", string), opt("status", string), opt("reason", string),
                opt("createdAt", timestamp), rep("metadata", metadataEntry))),

            record(WEBHOOK_EVENT, List.of(
                req("eventId", string), req("eventType", string), req("eventCategory", string),
                req("livemode", bool), opt("createdAt", timestamp), opt("objectId", string),
                opt("customerId", string), opt("subscriptionId", string), opt("invoiceId", string),
                opt("paymentIntentId", string), opt("chargeId", string), opt("status", string),
                req("amountMinor", int64), opt("currency", string), rep("metadata", metadataEntry),
                opt("clientReferenceId", string), req("attemptCount", int32),
                req("subtotalMinor", int64), req("taxMinor", int64))),

            record(CREATE_CUSTOMER_REQUEST, List.of(
                opt("email", string), opt("name", string), opt("description", string),
                rep("metadata", metadataEntry))),

            record(CREATE_CHECKOUT_SESSION_REQUEST, List.of(
                req("mode", string), opt("customerId", string), opt("customerEmail", string),
                rep("lineItems", lineItem), opt("currency", string), req("successUrl", string), opt("cancelUrl", string),
                opt("clientReferenceId", string), rep("metadata", metadataEntry),
                req("automaticTax", bool), req("taxIdCollection", bool),
                opt("customerUpdateAddress", string), opt("customerUpdateName", string))),

            record(CREATE_BILLING_PORTAL_SESSION_REQUEST, List.of(
                req("customerId", string), opt("returnUrl", string), opt("configurationId", string))),

            record(CREATE_SUBSCRIPTION_REQUEST, List.of(
                req("customerId", string), rep("items", lineItem), opt("collectionMethod", string),
                req("daysUntilDue", int32), rep("metadata", metadataEntry), req("automaticTax", bool))),

            record(CANCEL_SUBSCRIPTION_REQUEST, List.of(
                req("subscriptionId", string), req("cancelAtPeriodEnd", bool), req("prorate", bool))),

            record(RECORD_METER_EVENT_REQUEST, List.of(
                req("eventName", string), req("stripeCustomerId", string), req("value", string),
                opt("timestamp", timestamp))),

            record(CREATE_INVOICE_REQUEST, List.of(
                req("customerId", string), opt("subscriptionId", string), opt("collectionMethod", string),
                req("daysUntilDue", int32), opt("description", string), req("autoAdvance", bool),
                rep("metadata", metadataEntry), req("automaticTax", bool))),

            record(FINALIZE_INVOICE_REQUEST, List.of(
                req("invoiceId", string), req("autoAdvance", bool))),

            record(CREATE_REFUND_REQUEST, List.of(
                opt("paymentIntentId", string), opt("chargeId", string), req("amountMinor", int64),
                opt("reason", string), rep("metadata", metadataEntry))),

            record(CUSTOMER_LOOKUP, List.of(req("customerId", string))),
            record(SUBSCRIPTION_LOOKUP, List.of(req("subscriptionId", string))),
            record(LIST_SUBSCRIPTIONS_REQUEST, List.of(
                opt("customerId", string), opt("status", string), req("limit", int32), opt("startingAfter", string))),
            record(INVOICE_LOOKUP, List.of(req("invoiceId", string))),
            record(LIST_INVOICES_REQUEST, List.of(
                opt("customerId", string), opt("subscriptionId", string), opt("status", string),
                req("limit", int32), opt("startingAfter", string)))
        );
    }

    private static ProtocolTypeIdentity id(String name) {
        return new ProtocolTypeIdentity(OWNER, name);
    }

    private static PipelineTemplateTypeReference scalar(String name) {
        return new PipelineTemplateTypeReference.Scalar(name);
    }

    private static PipelineTemplateTypeReference contributed(ProtocolTypeIdentity identity) {
        return new PipelineTemplateTypeReference.Contributed(identity.qualifiedName());
    }

    private static ProtocolTypeDescriptor record(
        ProtocolTypeIdentity identity,
        List<PipelineTemplateTypeDefinition.Field> fields
    ) {
        return new ProtocolTypeDescriptor(identity, new PipelineTemplateTypeDefinition.RecordType(identity.typeName(), fields));
    }

    private static PipelineTemplateTypeDefinition.Field req(String name, PipelineTemplateTypeReference type) {
        return new PipelineTemplateTypeDefinition.Field(name, type);
    }

    private static PipelineTemplateTypeDefinition.Field opt(String name, PipelineTemplateTypeReference type) {
        return new PipelineTemplateTypeDefinition.Field(
            name, type, false, PipelineFieldPresence.OPTIONAL, PipelineFieldNullability.NULLABLE);
    }

    private static PipelineTemplateTypeDefinition.Field rep(String name, PipelineTemplateTypeReference type) {
        return new PipelineTemplateTypeDefinition.Field(name, type, true);
    }
}
