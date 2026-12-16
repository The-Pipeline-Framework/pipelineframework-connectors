package org.pipelineframework.connector.stripe;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Jackson 3 decoder converting raw Stripe webhook event JSON into canonical {@link StripeWebhookEvent}
 * values while safely ignoring unknown or newly introduced Stripe fields.
 */
public final class StripeWebhookDecoder {
    public static final String EVENT_CHECKOUT_SESSION_COMPLETED = "checkout.session.completed";
    public static final String EVENT_INVOICE_PAID = "invoice.paid";
    public static final String EVENT_INVOICE_PAYMENT_FAILED = "invoice.payment_failed";
    public static final String EVENT_SUBSCRIPTION_CREATED = "customer.subscription.created";
    public static final String EVENT_SUBSCRIPTION_UPDATED = "customer.subscription.updated";
    public static final String EVENT_SUBSCRIPTION_DELETED = "customer.subscription.deleted";
    public static final String EVENT_CHARGE_REFUNDED = "charge.refunded";

    private static final Map<String, String> EVENT_CATEGORIES = Map.of(
        EVENT_CHECKOUT_SESSION_COMPLETED, "CHECKOUT_COMPLETED",
        EVENT_INVOICE_PAID, "INVOICE_PAID",
        EVENT_INVOICE_PAYMENT_FAILED, "INVOICE_PAYMENT_FAILED",
        EVENT_SUBSCRIPTION_CREATED, "SUBSCRIPTION_CREATED",
        EVENT_SUBSCRIPTION_UPDATED, "SUBSCRIPTION_UPDATED",
        EVENT_SUBSCRIPTION_DELETED, "SUBSCRIPTION_DELETED",
        EVENT_CHARGE_REFUNDED, "CHARGE_REFUNDED"
    );

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    private StripeWebhookDecoder() {
    }

    public static StripeWebhookEvent decode(byte[] rawPayload) {
        if (rawPayload == null || rawPayload.length == 0) {
            throw new StripeWebhookVerificationException("empty-payload", "Webhook payload must not be empty");
        }
        final JsonNode root;
        try {
            root = MAPPER.readTree(rawPayload);
        } catch (JacksonException malformed) {
            throw new StripeWebhookVerificationException("malformed-json", "Webhook payload is not valid JSON");
        }
        if (root == null || !root.isObject()) {
            throw new StripeWebhookVerificationException("malformed-json", "Webhook payload must be a JSON object");
        }
        String eventId = StripeWireCodec.text(root, "id");
        String eventType = StripeWireCodec.text(root, "type");
        if (eventId == null || eventType == null) {
            throw new StripeWebhookVerificationException(
                "missing-event-fields", "Stripe webhook event must include id and type");
        }
        String category = EVENT_CATEGORIES.getOrDefault(eventType, "UNHANDLED");
        boolean livemode = root.path("livemode").asBoolean(false);
        Instant createdAt = StripeWireCodec.epochInstant(root, "created");

        JsonNode dataObject = root.path("data").path("object");
        String objectId = StripeWireCodec.text(dataObject, "id");
        String customerId = StripeWireCodec.idOrObjectId(dataObject, "customer");
        String subscriptionId = extractSubscriptionId(eventType, dataObject);
        String invoiceId = extractInvoiceId(eventType, dataObject);
        String paymentIntentId = StripeWireCodec.idOrObjectId(dataObject, "payment_intent");
        String chargeId = extractChargeId(eventType, dataObject);
        String status = extractStatus(eventType, dataObject);
        long amountMinor = extractAmountMinor(eventType, dataObject);
        String currency = StripeWireCodec.text(dataObject, "currency");
        List<StripeMetadataEntry> metadata = StripeWireCodec.metadata(dataObject.path("metadata"));
        String clientReferenceId = StripeWireCodec.text(dataObject, "client_reference_id");
        int attemptCount = Math.max(0, dataObject.path("attempt_count").asInt(0));
        long subtotalMinor = extractSubtotalMinor(eventType, dataObject);
        long taxMinor = extractTaxMinor(eventType, dataObject);

        return new StripeWebhookEvent(
            eventId,
            eventType,
            category,
            livemode,
            createdAt,
            objectId,
            customerId,
            subscriptionId,
            invoiceId,
            paymentIntentId,
            chargeId,
            status,
            amountMinor,
            currency,
            metadata,
            clientReferenceId,
            attemptCount,
            subtotalMinor,
            taxMinor);
    }

    private static String extractSubscriptionId(String eventType, JsonNode obj) {
        if (EVENT_SUBSCRIPTION_CREATED.equals(eventType)
            || EVENT_SUBSCRIPTION_UPDATED.equals(eventType)
            || EVENT_SUBSCRIPTION_DELETED.equals(eventType)) {
            return StripeWireCodec.text(obj, "id");
        }
        String direct = StripeWireCodec.idOrObjectId(obj, "subscription");
        if (direct != null) {
            return direct;
        }
        return StripeWireCodec.idOrObjectId(obj.path("parent").path("subscription_details"), "subscription");
    }

    private static String extractInvoiceId(String eventType, JsonNode obj) {
        if (EVENT_INVOICE_PAID.equals(eventType) || EVENT_INVOICE_PAYMENT_FAILED.equals(eventType)) {
            return StripeWireCodec.text(obj, "id");
        }
        String direct = StripeWireCodec.idOrObjectId(obj, "invoice");
        return direct != null ? direct : StripeWireCodec.idOrObjectId(obj, "latest_invoice");
    }

    private static String extractChargeId(String eventType, JsonNode obj) {
        if (EVENT_CHARGE_REFUNDED.equals(eventType)) {
            return StripeWireCodec.text(obj, "id");
        }
        return StripeWireCodec.idOrObjectId(obj, "charge");
    }

    private static String extractStatus(String eventType, JsonNode obj) {
        if (EVENT_CHECKOUT_SESSION_COMPLETED.equals(eventType)) {
            String paymentStatus = StripeWireCodec.text(obj, "payment_status");
            return paymentStatus != null ? paymentStatus : StripeWireCodec.text(obj, "status");
        }
        return StripeWireCodec.text(obj, "status");
    }

    private static long extractAmountMinor(String eventType, JsonNode obj) {
        return switch (eventType) {
            case EVENT_CHECKOUT_SESSION_COMPLETED -> obj.path("amount_total").asLong(0L);
            case EVENT_INVOICE_PAID -> obj.path("amount_paid").asLong(obj.path("amount_due").asLong(0L));
            case EVENT_INVOICE_PAYMENT_FAILED -> obj.path("amount_due").asLong(0L);
            case EVENT_CHARGE_REFUNDED -> obj.path("amount_refunded").asLong(obj.path("amount").asLong(0L));
            default -> obj.path("amount").asLong(0L);
        };
    }

    private static long extractSubtotalMinor(String eventType, JsonNode obj) {
        return switch (eventType) {
            case EVENT_CHECKOUT_SESSION_COMPLETED -> obj.path("amount_subtotal").asLong(0L);
            case EVENT_INVOICE_PAID, EVENT_INVOICE_PAYMENT_FAILED ->
                obj.hasNonNull("subtotal_excluding_tax")
                    ? obj.path("subtotal_excluding_tax").asLong(0L)
                    : obj.path("subtotal").asLong(0L);
            default -> 0L;
        };
    }

    private static long extractTaxMinor(String eventType, JsonNode obj) {
        return switch (eventType) {
            case EVENT_CHECKOUT_SESSION_COMPLETED -> obj.path("total_details").path("amount_tax").asLong(0L);
            case EVENT_INVOICE_PAID, EVENT_INVOICE_PAYMENT_FAILED -> StripeWireCodec.extractInvoiceTaxMinor(obj);
            default -> 0L;
        };
    }
}
