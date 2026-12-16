package org.pipelineframework.connector.stripe;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

    static final int MAX_STRIPE_METADATA_KEYS = 50;

    static void appendMetadata(
        Map<String, String> form,
        List<StripeMetadataEntry> userMetadata,
        String commandId,
        String occurrenceId,
        String requestSha256
    ) {
        Set<String> distinctKeys = new LinkedHashSet<>();
        if (userMetadata != null) {
            for (StripeMetadataEntry entry : userMetadata) {
                distinctKeys.add(entry.key());
            }
        }
        if (commandId != null) {
            distinctKeys.add(StripeValues.META_COMMAND_ID);
        }
        if (occurrenceId != null) {
            distinctKeys.add(StripeValues.META_OCCURRENCE_ID);
        }
        if (requestSha256 != null) {
            distinctKeys.add(StripeValues.META_REQUEST_SHA256);
        }
        if (distinctKeys.size() > MAX_STRIPE_METADATA_KEYS) {
            throw new IllegalArgumentException(
                "Stripe permits at most " + MAX_STRIPE_METADATA_KEYS
                    + " metadata keys including TPF correlation keys (got " + distinctKeys.size() + ")");
        }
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
            metadata(node.path("metadata")),
            node.path("amount_subtotal").asLong(0L),
            node.path("total_details").path("amount_tax").asLong(0L));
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
                String itemId = requireText(item, "id");
                String priceId = idOrObjectId(item, "price");
                long quantity = item.path("quantity").asLong(1L);
                Instant itemPeriodStart = epochInstant(item, "current_period_start");
                Instant itemPeriodEnd = epochInstant(item, "current_period_end");
                items.add(new StripeSubscriptionItem(itemId, priceId, quantity, itemPeriodStart, itemPeriodEnd));
            }
        }
        Instant currentPeriodStart = epochInstant(node, "current_period_start");
        Instant currentPeriodEnd = epochInstant(node, "current_period_end");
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
        JsonNode data = requireListData(node);
        boolean hasMore = requireHasMore(node);
        List<StripeSubscription> subscriptions = new ArrayList<>();
        for (JsonNode entry : data) {
            subscriptions.add(decodeSubscription(entry));
        }
        if (hasMore && subscriptions.isEmpty()) {
            throw new IllegalStateException("Stripe list response returned has_more=true with empty data");
        }
        String nextCursor = hasMore ? subscriptions.get(subscriptions.size() - 1).subscriptionId() : null;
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
            metadata(node.path("metadata")),
            extractInvoiceSubtotalExcludingTaxMinor(node),
            extractInvoiceTaxMinor(node));
    }

    static long extractInvoiceSubtotalExcludingTaxMinor(JsonNode node) {
        if (node == null || !node.isObject()) {
            return 0L;
        }
        if (node.hasNonNull("subtotal_excluding_tax")) {
            return node.path("subtotal_excluding_tax").asLong(0L);
        }
        long subtotal = node.path("subtotal").asLong(0L);
        long inclusiveTax = extractInclusiveInvoiceTaxMinor(node);
        return Math.subtractExact(subtotal, inclusiveTax);
    }

    static long extractInclusiveInvoiceTaxMinor(JsonNode node) {
        if (node == null || !node.isObject()) {
            return 0L;
        }
        JsonNode totalTaxes = node.path("total_taxes");
        if (totalTaxes.isArray() && !totalTaxes.isEmpty()) {
            long sum = 0L;
            for (JsonNode entry : totalTaxes) {
                if ("inclusive".equalsIgnoreCase(entry.path("tax_behavior").asString(""))) {
                    sum = Math.addExact(sum, entry.path("amount").asLong(0L));
                }
            }
            return sum;
        }
        JsonNode totalTaxAmounts = node.path("total_tax_amounts");
        if (totalTaxAmounts.isArray() && !totalTaxAmounts.isEmpty()) {
            long sum = 0L;
            for (JsonNode entry : totalTaxAmounts) {
                if (entry.path("inclusive").asBoolean(false)) {
                    sum = Math.addExact(sum, entry.path("amount").asLong(0L));
                }
            }
            return sum;
        }
        return 0L;
    }

    static long extractInvoiceTaxMinor(JsonNode node) {
        if (node == null || !node.isObject()) {
            return 0L;
        }
        JsonNode taxNode = node.get("tax");
        if (taxNode != null && taxNode.isNumber()) {
            return taxNode.asLong(0L);
        }
        // Stripe Basil (2025+) exposes invoice taxes under total_taxes[].amount (or total_tax_amounts[].amount)
        JsonNode totalTaxes = node.path("total_taxes");
        if (!totalTaxes.isArray() || totalTaxes.isEmpty()) {
            totalTaxes = node.path("total_tax_amounts");
        }
        if (totalTaxes.isArray()) {
            long sum = 0L;
            for (JsonNode entry : totalTaxes) {
                sum = Math.addExact(sum, entry.path("amount").asLong(0L));
            }
            return sum;
        }
        return 0L;
    }

    static StripeInvoicePage decodeInvoicePage(JsonNode node) {
        JsonNode data = requireListData(node);
        boolean hasMore = requireHasMore(node);
        List<StripeInvoice> invoices = new ArrayList<>();
        for (JsonNode entry : data) {
            invoices.add(decodeInvoice(entry));
        }
        if (hasMore && invoices.isEmpty()) {
            throw new IllegalStateException("Stripe list response returned has_more=true with empty data");
        }
        String nextCursor = hasMore ? invoices.get(invoices.size() - 1).invoiceId() : null;
        return new StripeInvoicePage(invoices, hasMore, nextCursor);
    }

    private static JsonNode requireListData(JsonNode node) {
        if (node == null || !node.isObject() || !node.path("data").isArray()) {
            throw new IllegalStateException("Stripe list response is missing required 'data' array");
        }
        return node.path("data");
    }

    private static boolean requireHasMore(JsonNode node) {
        JsonNode hasMore = node.get("has_more");
        if (hasMore == null || !hasMore.isBoolean()) {
            throw new IllegalStateException("Stripe list response is missing required boolean 'has_more'");
        }
        return hasMore.asBoolean();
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
            String key = entry.getKey();
            if (StripeValues.FORBIDDEN_RESUME_TOKEN_KEY.equalsIgnoreCase(key)) {
                continue;
            }
            if (key == null || key.isBlank() || key.codePoints().anyMatch(Character::isISOControl)) {
                // Preserve forward compatibility with remote Stripe metadata keys containing control chars
                // (e.g. internal newlines created outside TPF) without breaking reads or reconciliation.
                continue;
            }
            entries.add(new StripeMetadataEntry(key, entry.getValue()));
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
