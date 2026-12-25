package org.pipelineframework.connector.query.dynamodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Currency;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.QueryOutcome;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;

class DynamoDbQueryPlanAndProjectorTest {

    enum PaymentState {
        APPROVED,
        REJECTED
    }

    record LookupInput(String pk, String sk, Optional<List<String>> statuses, String fromSk, String toSk) {
    }

    record Address(String city, String country) {
    }

    record RichItemView(
        UUID id,
        String status,
        BigDecimal amount,
        Currency currency,
        Instant createdAt,
        Instant expiresAt,
        OffsetDateTime offsetTtl,
        LocalDate businessDate,
        Path filePath,
        PaymentState state,
        boolean verified,
        byte[] digest,
        Optional<String> memo,
        Optional<String> explicitNullField,
        Address address,
        List<String> tags,
        Set<Integer> codes,
        Map<String, String> labels
    ) {
    }

    record PartialProjectedView(String id, String city, String status) {
    }

    record BadMapKeyView(Map<Integer, String> lookup) {
    }

    record BadWildcardMapKeyView(Map<? extends Integer, String> lookup) {
    }

    @Test
    void buildsSafeExpressionsWithReservedKeywordsAdr0016NullsAndUnmappedFallbackProjections() {
        Map<String, DynamoDbPredicate> filter = new LinkedHashMap<>();
        filter.put("status", new DynamoDbPredicate("in", List.of("input.statuses")));
        filter.put("memo", new DynamoDbPredicate("exists", List.of(true)));
        filter.put("deletedAt", new DynamoDbPredicate("isNull", List.of(true)));
        filter.put("activeNote", new DynamoDbPredicate("isNull", List.of(false)));
        filter.put("address.city", new DynamoDbPredicate("beginsWith", List.of("Mad")));

        DynamoDbQueryPartitionConfiguration cfg = new DynamoDbQueryPartitionConfiguration(
            Optional.of("tpf-app-snapshots"),
            Optional.of("gsi-tenant-created"),
            Map.of("pk", "input.pk"),
            Optional.of(Map.of("sk", new DynamoDbPredicate("between", List.of("input.fromSk", "input.toSk")))),
            Optional.of(filter),
            Optional.of(Map.of("city", "address.city")),
            Optional.of(false),
            Optional.of(false),
            List.of("pk", "sk"),
            Optional.of(10));

        DynamoDbQueryPlan plan = DynamoDbQueryPlan.fromQueryPartition("query.partition", cfg);
        LookupInput input = new LookupInput(
            "order#tenant-1", "sk-1", Optional.of(List.of("APPROVED", "PENDING")), "2026-01", "2026-12");

        QueryRequest req = plan.buildQueryRequest("tpf-app-snapshots", input, PartialProjectedView.class);
        assertEquals("tpf-app-snapshots", req.tableName());
        assertEquals("gsi-tenant-created", req.indexName());
        assertEquals(Boolean.FALSE, req.scanIndexForward());
        // Limit is NOT forwarded to DynamoDB when a post-query FilterExpression is present
        assertEquals(null, req.limit());

        assertTrue(req.keyConditionExpression().contains("BETWEEN"));
        assertTrue(req.filterExpression().contains("IN ("));
        assertTrue(req.filterExpression().contains("attribute_exists("));
        assertTrue(req.filterExpression().contains("attribute_type("));
        assertTrue(req.filterExpression().contains("NOT attribute_type("));
        assertTrue(req.filterExpression().contains("begins_with("));

        // Reserved keywords and unmapped fallback components (id, status) + uniqueBy (pk, sk) are projected via names
        assertTrue(req.expressionAttributeNames().containsValue("status"));
        assertTrue(req.expressionAttributeNames().containsValue("id"));
        assertTrue(req.expressionAttributeNames().containsValue("pk"));
        assertTrue(req.expressionAttributeNames().containsValue("sk"));
        assertTrue(req.expressionAttributeNames().containsValue("address"));
        assertTrue(req.expressionAttributeNames().containsValue("city"));
        assertTrue(req.expressionAttributeValues().containsValue(AttributeValue.fromS("NULL")));
    }

    @Test
    void stripsOverlappingChildPathsInProjectionExpression() {
        DynamoDbGetItemConfiguration cfg = new DynamoDbGetItemConfiguration(
            Optional.of("orders"),
            Map.of("pk", "input.pk", "sk", "input.sk"),
            Optional.of(Map.of("address", "address", "city", "address.city")),
            Optional.of(true));
        DynamoDbQueryPlan plan = DynamoDbQueryPlan.fromGetItem("get.item", cfg);
        GetItemRequest req = plan.buildGetItemRequest(
            "orders", new LookupInput("p1", "s1", Optional.empty(), "", ""), Map.class);

        assertEquals(Boolean.TRUE, req.consistentRead());
        // Only parent "address" should appear, not both "address" and "address.city"
        assertFalse(req.projectionExpression().contains("."));
    }

    @Test
    void rejectsUnsafePredicatesMissingUniqueByInvertedBetweenAndNullBindings() {
        // Missing uniqueBy
        assertThrows(IllegalArgumentException.class, () -> DynamoDbQueryPlan.fromQueryPartition(
            "query.partition",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl"), Optional.empty(), Map.of("pk", "p1"), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), List.of(), Optional.empty())));

        // Unsupported sortCondition operator ("contains" is FilterExpression only, not KeyConditionExpression)
        assertThrows(IllegalArgumentException.class, () -> DynamoDbQueryPlan.fromQueryPartition(
            "query.partition",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl"), Optional.empty(), Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("contains", List.of("x")))),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), List.of("sk"), Optional.empty())));

        // Inverted between bounds
        DynamoDbQueryPlan betweenPlan = DynamoDbQueryPlan.fromQueryPartition(
            "query.partition",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl"), Optional.empty(), Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("between", List.of("z", "a")))),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), List.of("sk"), Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> betweenPlan.buildQueryRequest("tbl", Map.of(), Map.class));

        // Optional.empty() binding in 'in' predicate rejected
        DynamoDbQueryPlan inPlan = DynamoDbQueryPlan.fromQueryPartition(
            "query.partition",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl"), Optional.empty(), Map.of("pk", "p1"), Optional.empty(),
                Optional.of(Map.of("status", new DynamoDbPredicate("in", List.of("input.statuses")))),
                Optional.empty(), Optional.empty(), Optional.empty(), List.of("sk"), Optional.empty()));
        LookupInput emptyOptInput = new LookupInput("p1", "s1", Optional.empty(), "", "");
        assertThrows(IllegalArgumentException.class, () -> inPlan.buildQueryRequest("tbl", emptyOptInput, Map.class));

        // Invalid attribute path injection rejected
        assertThrows(IllegalArgumentException.class, () -> DynamoDbQueryPlan.fromGetItem(
            "get.item",
            new DynamoDbGetItemConfiguration(Optional.of("tbl"), Map.of("$where", "1"), Optional.empty(), Optional.empty())));
    }

    @Test
    void projectsRichDynamoDbItemsIncludingTtlEpochSecondsAndEnforcesOrderingGuard() {
        UUID id = UUID.randomUUID();
        Instant created = Instant.parse("2026-12-25T09:00:00Z");
        Instant expiry = Instant.parse("2030-01-01T00:00:00Z");

        Map<String, AttributeValue> item = new LinkedHashMap<>();
        item.put("id", AttributeValue.fromS(id.toString()));
        item.put("status", AttributeValue.fromS("APPROVED"));
        item.put("amount", AttributeValue.fromN("49.95"));
        item.put("currency", AttributeValue.fromS("EUR"));
        item.put("createdAt", AttributeValue.fromS(created.toString()));
        item.put("expiresAt", AttributeValue.fromN(Long.toString(expiry.getEpochSecond())));
        item.put("offsetTtl", AttributeValue.fromN(Long.toString(expiry.getEpochSecond())));
        item.put("businessDate", AttributeValue.fromS("2026-12-25"));
        item.put("filePath", AttributeValue.fromS("/tmp/batch.csv"));
        item.put("state", AttributeValue.fromS("APPROVED"));
        item.put("verified", AttributeValue.fromBool(true));
        item.put("digest", AttributeValue.fromB(SdkBytes.fromByteArray(new byte[] {7, 8, 9})));
        item.put("explicitNullField", AttributeValue.fromNul(true));
        item.put("address", AttributeValue.fromM(Map.of(
            "city", AttributeValue.fromS("Madrid"),
            "country", AttributeValue.fromS("ES"))));
        item.put("tags", AttributeValue.fromL(List.of(AttributeValue.fromS("vip"), AttributeValue.fromS("eu"))));
        item.put("codes", AttributeValue.fromNs(List.of("10", "20")));
        item.put("labels", AttributeValue.fromM(Map.of("env", AttributeValue.fromS("prod"))));

        RichItemView view = DynamoDbItemProjector.project(item, RichItemView.class, Map.of());
        assertEquals(id, view.id());
        assertEquals(new BigDecimal("49.95"), view.amount());
        assertEquals(Currency.getInstance("EUR"), view.currency());
        assertEquals(created, view.createdAt());
        assertEquals(expiry, view.expiresAt());
        assertEquals(expiry.atOffset(ZoneOffset.UTC), view.offsetTtl());
        assertEquals(LocalDate.of(2026, 12, 25), view.businessDate());
        assertEquals(Path.of("/tmp/batch.csv"), view.filePath());
        assertEquals(PaymentState.APPROVED, view.state());
        assertTrue(view.verified());
        assertArrayEquals(new byte[] {7, 8, 9}, view.digest());
        assertEquals(Optional.empty(), view.memo());
        assertEquals(Optional.empty(), view.explicitNullField());
        assertEquals(new Address("Madrid", "ES"), view.address());
        assertEquals(List.of("vip", "eu"), view.tags());
        assertEquals(Set.of(10, 20), view.codes());
        assertEquals(Map.of("env", "prod"), view.labels());

        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("lookup", AttributeValue.fromM(Map.of("1", AttributeValue.fromS("a")))),
            BadMapKeyView.class,
            Map.of()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("lookup", AttributeValue.fromM(Map.of("1", AttributeValue.fromS("a")))),
            BadWildcardMapKeyView.class,
            Map.of()));

        // BigInteger and Float exactness in query predicate binding
        DynamoDbQueryPlan numPlan = DynamoDbQueryPlan.fromQueryPartition(
            "query.partition",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl"), Optional.empty(), Map.of("pk", BigInteger.valueOf(42)), Optional.empty(),
                Optional.of(Map.of("ratio", new DynamoDbPredicate("eq", List.of(0.1f)))),
                Optional.empty(), Optional.empty(), Optional.empty(), List.of("pk"), Optional.empty()));
        QueryRequest numReq = numPlan.buildQueryRequest("tbl", Map.of(), Map.class);
        assertTrue(numReq.expressionAttributeValues().containsValue(AttributeValue.fromN("42")));
        assertTrue(numReq.expressionAttributeValues().containsValue(AttributeValue.fromN("0.1")));

        // OrderingGuard rejects duplicate tuple and list-valued ordering attributes
        DynamoDbQueryPlan.OrderingGuard guard = new DynamoDbQueryPlan.OrderingGuard(List.of("pk", "sk"));
        guard.validateNext(Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s1")));
        assertThrows(IllegalStateException.class, () -> guard.validateNext(
            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s1"))));
        assertThrows(IllegalStateException.class, () -> guard.validateNext(
            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromL(List.of(AttributeValue.fromS("s2"))))));
    }

    @Test
    void classifiesAuthTransientAndTerminalOutcomes() {
        DynamoDbException auth = (DynamoDbException) DynamoDbException.builder()
            .statusCode(400)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDeniedException").build())
            .build();
        assertInstanceOf(QueryOutcome.AuthenticationRequired.class,
            DynamoDbQueryConnector.classifyOutcome("get.item", null, auth));

        assertInstanceOf(QueryOutcome.TemporarilyUnavailable.class,
            DynamoDbQueryConnector.classifyOutcome("get.item", null,
                ProvisionedThroughputExceededException.builder().message("throttled").build()));

        assertInstanceOf(QueryOutcome.TerminalFailure.class,
            DynamoDbQueryConnector.classifyOutcome("get.item", null, new IllegalStateException("boom")));
    }
}
