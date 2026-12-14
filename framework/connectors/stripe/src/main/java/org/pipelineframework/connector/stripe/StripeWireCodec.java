package org.pipelineframework.connector.stripe;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Internal wire encoder/decoder translating between Stripe REST form/JSON payloads and canonical
 * {@code tpf.stripe.*} records without exposing Stripe wire structures into pipeline state.
 */
final class StripeWireCodec {
    private static final ObjectMapper CANONICAL_JSON = JsonMapper.builder()
        .configure(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY, true)
        .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
        .build();

    private StripeWireCodec() {
    }

    static JsonNode readJson(String body) {
        if (body == null || body.isBlank()) {
            return CANONICAL_JSON.createObjectNode();
        }
        return CANONICAL_JSON.readTree(body);
    }

    static String canonicalInputSha256(Object input) {
        String json = CANONICAL_JSON.writeValueAsString(input);
        return StripeValues.sha256Hex(json);
    }

    static String encodeForm(Map<String, String> params) {
        if (params == null || params.isEmpty()) {
            return "";
        }
        StringBuilder builder = new StringBuilder();
        boolean first = true;
        for (Map.Entry<String, String> entry : params.entrySet()) {
            if (entry.getValue() == null) {
                continue;
            }
            if (!first) {
                builder.append('&');
            }
            first = false;
            builder.append(urlEncode(entry.getKey()))
                .append('=')
                .append(urlEncode(entry.getValue()));
        }
        return builder.toString();
    }

    static String encodePathSegment(String raw) {
        String validated = StripeValues.requireNonBlank(raw, "Stripe resource ID");
        if (!validated.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) {
            throw new IllegalArgumentException("Invalid Stripe resource identifier format");
        }
        return urlEncode(validated);
    }

    static String urlEncode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    static void appendMetadata(
        Map<String, String> form,
        List<StripeMetadataEntry> userMetadata,
        String commandId,
        String occurrenceId,
        String requestSha256
    ) {
        if (userMetadata != null) {
            for (StripeMetadataEntry entry : userMetadata) {
                form.put("metadata[" + entry.key() + "]", entry.value());
            }
        }
        if (commandId != null) {
            form.put("metadata[" + StripeValues.META_COMMAND_ID + "]", commandId);
        }
        if (occurrenceId != null) {
            form.put("metadata[" + StripeValues.META_OCCURRENCE_ID + "]", occurrenceId);
        }
        if (requestSha256 != null) {
            form.put("metadata[" + StripeValues.META_REQUEST_SHA256 + "]", requestSha256);
        }
    }

    static StripeCustomer decodeCustomer(JsonNode node) {
        return new StripeCustomer(
            requireText(node, "id"),
            text(node, "email"),
            text(node, "name"),
            text(node, "description"),
            text(node, "currency"),
            epochInstant(node, "created"),
            node.path("livemode").asBoolean(false),
            metadata(node.path("metadata")));
    }

    static StripeCheckoutSession decodeCheckoutSession(JsonNode node) {
        return new StripeCheckoutSession(
            requireText(node, "id"),
            text(node, "url"),
            text(node, "status"),
            text(node, "payment_status"),
            text(node, "mode"),
            idOrObjectId(node, "customer"),
            idOrObjectId(node, "subscription"),
            idOrObjectId(node, "payment_intent"),
            node.path("amount_total").asLong(0L),
            text(node, "currency"),
            epochInstant(node, "expires_at"),
            node.path("livemode").asBoolean(false),
            metadata(node.path("metadata")));
    }

    static StripeBillingPortalSession decodeBillingPortalSession(JsonNode node) {
        return new StripeBillingPortalSession(
            requireText(node, "id"),
            requireText(node, "url"),
            idOrObjectId(node, "customer"),
            text(node, "return_url"),
            epochInstant(node, "created"),
            node.path("livemode").asBoolean(false));
    }

    static StripeSubscription decodeSubscription(JsonNode node) {
        List<StripeSubscriptionItem> items = new ArrayList<>();
        JsonNode itemsData = node.path("items").path("data");
        if (itemsData.isArray()) {
            for (JsonNode item : itemsData) {
                String itemId = text(item, "id");
                if (itemId != null) {
                    String priceId = idOrObjectId(item, "price");
                    long quantity = item.path("quantity").asLong(1L);
                    items.add(new StripeSubscriptionItem(itemId, priceId, quantity));
                }
            }
        }
        Instant currentPeriodStart = epochInstant(node, "current_period_start");
        Instant currentPeriodEnd = epochInstant(node, "current_period_end");
        if (currentPeriodStart == null && itemsData.isArray() && !itemsData.isEmpty()) {
            currentPeriodStart = epochInstant(itemsData.get(0), "current_period_start");
        }
        if (currentPeriodEnd == null && itemsData.isArray() && !itemsData.isEmpty()) {
            currentPeriodEnd = epochInstant(itemsData.get(0), "current_period_end");
        }
        return new StripeSubscription(
            requireText(node, "id"),
            idOrObjectId(node, "customer"),
            text(node, "status"),
            node.path("cancel_at_period_end").asBoolean(false),
            currentPeriodStart,
            currentPeriodEnd,
            epochInstant(node, "canceled_at"),
            idOrObjectId(node, "latest_invoice"),
            items,
            node.path("livemode").asBoolean(false),
            metadata(node.path("metadata")));
    }

    static StripeSubscriptionPage decodeSubscriptionPage(JsonNode node) {
        List<StripeSubscription> subscriptions = new ArrayList<>();
        JsonNode data = node.path("data");
        if (data.isArray()) {
            for (JsonNode entry : data) {
                subscriptions.add(decodeSubscription(entry));
            }
        }
        boolean hasMore = node.path("has_more").asBoolean(false);
        String nextCursor = hasMore && !subscriptions.isEmpty()
            ? subscriptions.get(subscriptions.size() - 1).subscriptionId()
            : null;
        return new StripeSubscriptionPage(subscriptions, hasMore, nextCursor);
    }

    static StripeInvoice decodeInvoice(JsonNode node) {
        String subscriptionId = idOrObjectId(node, "subscription");
        if (subscriptionId == null) {
            subscriptionId = idOrObjectId(node.path("parent").path("subscription_details"), "subscription");
        }
        return new StripeInvoice(
            requireText(node, "id"),
            idOrObjectId(node, "customer"),
            subscriptionId,
            text(node, "status"),
            text(node, "number"),
            text(node, "hosted_invoice_url"),
            text(node, "invoice_pdf"),
            node.path("amount_due").asLong(0L),
            node.path("amount_paid").asLong(0L),
            node.path("amount_remaining").asLong(0L),
            text(node, "currency"),
            epochInstant(node, "created"),
            node.path("livemode").asBoolean(false),
            metadata(node.path("metadata")));
    }

    static StripeInvoicePage decodeInvoicePage(JsonNode node) {
        List<StripeInvoice> invoices = new ArrayList<>();
        JsonNode data = node.path("data");
        if (data.isArray()) {
            for (JsonNode entry : data) {
                invoices.add(decodeInvoice(entry));
            }
        }
        boolean hasMore = node.path("has_more").asBoolean(false);
        String nextCursor = hasMore && !invoices.isEmpty()
            ? invoices.get(invoices.size() - 1).invoiceId()
            : null;
        return new StripeInvoicePage(invoices, hasMore, nextCursor);
    }

    static StripeMeterEventReceipt decodeMeterEventReceipt(JsonNode node, String fallbackIdentifier) {
        String identifier = text(node, "identifier");
        if (identifier == null) {
            identifier = fallbackIdentifier;
        }
        String stripeCustomerId = text(node.path("payload"), "stripe_customer_id");
        return new StripeMeterEventReceipt(
            identifier,
            requireText(node, "event_name"),
            stripeCustomerId,
            epochInstant(node, "timestamp"),
            node.path("livemode").asBoolean(false));
    }

    static StripeRefund decodeRefund(JsonNode node) {
        return new StripeRefund(
            requireText(node, "id"),
            idOrObjectId(node, "payment_intent"),
            idOrObjectId(node, "charge"),
            node.path("amount").asLong(0L),
            text(node, "currency"),
            text(node, "status"),
            text(node, "reason"),
            epochInstant(node, "created"),
            metadata(node.path("metadata")));
    }

    static List<StripeMetadataEntry> metadata(JsonNode metadataNode) {
        if (metadataNode == null || !metadataNode.isObject()) {
            return List.of();
        }
        TreeMap<String, String> sorted = new TreeMap<>();
        for (Map.Entry<String, JsonNode> entry : metadataNode.properties()) {
            if (entry.getValue() != null && !entry.getValue().isNull()) {
                sorted.put(entry.getKey(), entry.getValue().asString(""));
            }
        }
        List<StripeMetadataEntry> entries = new ArrayList<>(sorted.size());
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            if (!StripeValues.FORBIDDEN_RESUME_TOKEN_KEY.equalsIgnoreCase(entry.getKey())) {
                entries.add(new StripeMetadataEntry(entry.getKey(), entry.getValue()));
            }
        }
        return List.copyOf(entries);
    }

    static boolean matchesCorrelationMetadata(
        List<StripeMetadataEntry> metadata,
        String expectedCommandId,
        String expectedOccurrenceId,
        String expectedRequestSha256
    ) {
        String commandId = null;
        String occurrenceId = null;
        String requestSha256 = null;
        for (StripeMetadataEntry entry : metadata) {
            if (StripeValues.META_COMMAND_ID.equals(entry.key())) {
                commandId = entry.value();
            } else if (StripeValues.META_OCCURRENCE_ID.equals(entry.key())) {
                occurrenceId = entry.value();
            } else if (StripeValues.META_REQUEST_SHA256.equals(entry.key())) {
                requestSha256 = entry.value();
            }
        }
        return expectedCommandId.equals(commandId)
            && expectedOccurrenceId.equals(occurrenceId)
            && expectedRequestSha256.equals(requestSha256);
    }

    static String text(JsonNode node, String field) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        JsonNode value = node.get(field);
        if (value == null || value.isNull() || value.isMissingNode()) {
            return null;
        }
        String text = value.asString(null);
        return (text == null || text.isBlank()) ? null : text;
    }

    static String requireText(JsonNode node, String field) {
        String value = text(node, field);
        if (value == null) {
            throw new IllegalStateException("Stripe response is missing required field '" + field + "'");
        }
        return value;
    }

    static String idOrObjectId(JsonNode node, String field) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        JsonNode value = node.get(field);
        if (value == null || value.isNull() || value.isMissingNode()) {
            return null;
        }
        if (value.isString()) {
            String s = value.asString(null);
            return (s == null || s.isBlank()) ? null : s;
        }
        if (value.isObject()) {
            return text(value, "id");
        }
        return null;
    }

    static Instant epochInstant(JsonNode node, String field) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return null;
        }
        JsonNode value = node.get(field);
        if (value == null || value.isNull() || value.isMissingNode() || !value.isNumber()) {
            return null;
        }
        long epochSeconds = value.asLong();
        return epochSeconds > 0 ? Instant.ofEpochSecond(epochSeconds) : null;
    }
}
