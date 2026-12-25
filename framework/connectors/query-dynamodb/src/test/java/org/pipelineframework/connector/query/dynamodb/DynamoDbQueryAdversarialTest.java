package org.pipelineframework.connector.query.dynamodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import io.smallrye.mutiny.Multi;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.QueryInvocation;
import org.pipelineframework.connector.QueryOperation;
import org.pipelineframework.connector.QueryOutcome;
import org.pipelineframework.connector.QueryStream;
import org.pipelineframework.connector.StreamingQueryOperation;
import org.pipelineframework.connector.query.dynamodb.fixture.PackagePrivateInputFixture;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryResponse;

/**
 * Requirements-first adversarial verification suite for {@code query-dynamodb-connector}
 * ({@code dynamodb.query@1}), covering obligations CON-01 through CON-09 (ADR-0105).
 */
class DynamoDbQueryAdversarialTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    record SimpleRow(String id) {
    }

    record OptionalOnlyView(Optional<String> memo) {
    }

    record BigIntRow(BigInteger huge) {
    }

    record FloatRow(float value) {
    }

    record DoubleRow(double value) {
    }

    record PrimitiveRow(int count) {
    }

    record ListOfStringRow(List<String> items) {
    }

    record SetOfStringRow(Set<String> items) {
    }

    record MapOfStringRow(Map<String, String> labels) {
    }

    record OptionalCollectionRow(
        List<Optional<String>> optList,
        Set<Optional<String>> optSet,
        Map<String, Optional<String>> optMap,
        List<AttributeValue> rawAttrs
    ) {
    }

    record WildcardAndRawMapRow(
        Map<String, ?> wildcardMap,
        @SuppressWarnings("rawtypes") Map rawMap,
        List<? extends UUID> boundedUuids
    ) {
    }

    record LowerBoundedWildcardRow(List<? super String> items) {
    }

    record BinaryInput(byte[] prefix, byte[] low, byte[] high) {
    }

    record StringBoundsInput(String low, String high) {
    }

    record BigIntInput(BigInteger threshold) {
    }

    // CON-01: Multi-page filtered pagination with empty intermediate pages and semantic limit
    @Test
    void multiPageFilteredPaginationSurvivesEmptyPagesAndEnforcesSemanticLimit() throws Exception {
        AtomicInteger pageRequests = new AtomicInteger();
        List<QueryRequest> capturedRequests = new ArrayList<>();
        DynamoDbAsyncClient fakeClient = new StubDynamoDbAsyncClient() {
            @Override
            public CompletableFuture<QueryResponse> query(QueryRequest request) {
                capturedRequests.add(request);
                int page = pageRequests.incrementAndGet();
                return switch (page) {
                    case 1 -> CompletableFuture.completedFuture(QueryResponse.builder()
                        .items(List.of(
                            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s1"),
                                "id", AttributeValue.fromS("r1"))))
                        .lastEvaluatedKey(Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s1")))
                        .build());
                    case 2 -> CompletableFuture.completedFuture(QueryResponse.builder()
                        .items(List.of()) // Empty filtered page with non-empty LEK
                        .lastEvaluatedKey(Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s2")))
                        .build());
                    case 3 -> CompletableFuture.completedFuture(QueryResponse.builder()
                        .items(List.of(
                            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s3"),
                                "id", AttributeValue.fromS("r3")),
                            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s4"),
                                "id", AttributeValue.fromS("r4")),
                            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s5"),
                                "id", AttributeValue.fromS("r5"))))
                        .lastEvaluatedKey(Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s5")))
                        .build());
                    default -> CompletableFuture.completedFuture(QueryResponse.builder()
                        .items(List.of(
                            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s6"),
                                "id", AttributeValue.fromS("r6"))))
                        .build());
                };
            }
        };

        DynamoDbQueryConnector connector = DynamoDbQueryConnector.forClient(fakeClient, Optional.of("orders"));
        StreamingQueryOperation<Object, DynamoDbQueryPartitionConfiguration, Object> op =
            queryPartitionOp(connector);

        DynamoDbQueryPartitionConfiguration cfg = new DynamoDbQueryPartitionConfiguration(
            Optional.empty(),
            Optional.empty(),
            Map.of("pk", "p1"),
            Optional.empty(),
            Optional.of(Map.of("status", new DynamoDbPredicate("eq", List.of("APPROVED")))),
            Optional.empty(),
            Optional.of(true),
            Optional.of(true),
            List.of("pk", "sk"),
            Optional.of(3));

        QueryStream<Object> stream = op.query(new QueryInvocation<>(
            Map.of(),
            cfg,
            cast(SimpleRow.class),
            ConnectorExecutionContext.empty()));

        List<Object> rows = Multi.createFrom().publisher(stream.rows())
            .collect().asList().await().atMost(TIMEOUT);
        stream.termination().toCompletableFuture().get(10, TimeUnit.SECONDS);

        assertEquals(List.of(new SimpleRow("r1"), new SimpleRow("r3"), new SimpleRow("r4")), rows);
        assertEquals(3, pageRequests.get(), "Must fetch across empty page 2 and stop before page 4 once limit=3 is met");
        assertTrue(capturedRequests.getFirst().limit() == null,
            "Must NOT forward raw DynamoDB page limit when a FilterExpression is active");
    }

    // CON-02: Reactive Streams 1.3 signal serialization, re-entrancy, demand saturation, single-subscription
    @Test
    void pagePublisherEnforcesRs13SerializationAndDoesNotDropReEntrantTerminalSignals() throws Exception {
        List<Map<String, AttributeValue>> items = List.of(
            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s1"), "id", AttributeValue.fromS("1")),
            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromS("s2"), "id", AttributeValue.fromS("2")));

        // Synchronous upstream that emits immediately inside request() and completes synchronously on final request
        SdkPublisher<Map<String, AttributeValue>> syncUpstream = subscriber -> {
            AtomicInteger idx = new AtomicInteger();
            AtomicBoolean cancelled = new AtomicBoolean();
            subscriber.onSubscribe(new Subscription() {
                @Override
                public void request(long n) {
                    if (cancelled.get()) {
                        return;
                    }
                    long remaining = n;
                    while (remaining > 0 && !cancelled.get()) {
                        int i = idx.getAndIncrement();
                        if (i < items.size()) {
                            remaining--;
                            subscriber.onNext(items.get(i));
                        } else {
                            subscriber.onComplete();
                            return;
                        }
                    }
                }

                @Override
                public void cancel() {
                    cancelled.set(true);
                }
            });
        };

        DynamoDbQueryPlan.OrderingGuard guard = new DynamoDbQueryPlan.OrderingGuard(List.of("pk", "sk"));
        DynamoDbPagePublisher<String> publisher = new DynamoDbPagePublisher<>(
            syncUpstream,
            guard,
            item -> item.get("id").s(),
            Optional.empty());

        AtomicInteger activeDepth = new AtomicInteger();
        AtomicInteger maxDepth = new AtomicInteger();
        AtomicBoolean completed = new AtomicBoolean();
        List<String> received = new ArrayList<>();

        publisher.subscribe(new Flow.Subscriber<>() {
            private Flow.Subscription sub;

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                this.sub = subscription;
                subscription.request(1);
            }

            @Override
            public void onNext(String item) {
                int depth = activeDepth.incrementAndGet();
                maxDepth.accumulateAndGet(depth, Math::max);
                try {
                    received.add(item);
                    // Synchronous re-entrant request triggers either next item or onComplete while inside onNext
                    sub.request(1);
                } finally {
                    activeDepth.decrementAndGet();
                }
            }

            @Override
            public void onError(Throwable throwable) {
                throw new AssertionError("Unexpected error", throwable);
            }

            @Override
            public void onComplete() {
                int depth = activeDepth.incrementAndGet();
                maxDepth.accumulateAndGet(depth, Math::max);
                try {
                    completed.set(true);
                } finally {
                    activeDepth.decrementAndGet();
                }
            }
        });

        publisher.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(List.of("1", "2"), received);
        assertTrue(completed.get(), "Re-entrant synchronous onComplete must not be dropped");
        // Verify single-subscription rule on second subscribe
        AtomicReference<Throwable> secondSubError = new AtomicReference<>();
        publisher.subscribe(new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
            }

            @Override
            public void onNext(String item) {
            }

            @Override
            public void onError(Throwable throwable) {
                secondSubError.set(throwable);
            }

            @Override
            public void onComplete() {
            }
        });
        assertInstanceOf(IllegalStateException.class, secondSubError.get());
    }

    @Test
    void pagePublisherRejectsNonPositiveDemandHandlesDemandSaturationAndCancelsCleanly() throws Exception {
        AtomicLong requestedTotal = new AtomicLong();
        AtomicBoolean upstreamCancelled = new AtomicBoolean();
        SdkPublisher<Map<String, AttributeValue>> upstream = subscriber -> subscriber.onSubscribe(new Subscription() {
            @Override
            public void request(long n) {
                requestedTotal.addAndGet(n);
            }

            @Override
            public void cancel() {
                upstreamCancelled.set(true);
            }
        });

        // 1. Non-positive demand -> IllegalArgumentException and upstream cancel
        DynamoDbPagePublisher<String> badDemandPub = new DynamoDbPagePublisher<>(
            upstream,
            new DynamoDbQueryPlan.OrderingGuard(List.of("pk")),
            item -> item.get("pk").s(),
            Optional.of(5));
        AtomicReference<Throwable> err = new AtomicReference<>();
        badDemandPub.subscribe(new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.request(0);
            }

            @Override
            public void onNext(String item) {
            }

            @Override
            public void onError(Throwable throwable) {
                err.set(throwable);
            }

            @Override
            public void onComplete() {
            }
        });
        assertInstanceOf(IllegalArgumentException.class, err.get());
        assertTrue(upstreamCancelled.get());
        assertTrue(badDemandPub.termination().toCompletableFuture().isCompletedExceptionally());

        // 2. Semantic limit caps upstream demand even when downstream requests Long.MAX_VALUE
        requestedTotal.set(0);
        upstreamCancelled.set(false);
        DynamoDbPagePublisher<String> cappedPub = new DynamoDbPagePublisher<>(
            upstream,
            new DynamoDbQueryPlan.OrderingGuard(List.of("pk")),
            item -> item.get("pk").s(),
            Optional.of(3));
        cappedPub.subscribe(new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.request(Long.MAX_VALUE);
                subscription.request(10);
                subscription.cancel();
            }

            @Override
            public void onNext(String item) {
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onComplete() {
            }
        });
        assertEquals(3L, requestedTotal.get(), "Upstream demand must never exceed semantic limit");
        assertTrue(upstreamCancelled.get());
        cappedPub.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    // CON-03: GSI uniqueBy validation + runtime missing/non-scalar uniqueBy + get.item existence preservation
    @Test
    void gsiUniqueByValidationAndGetItemExistencePreservation() throws Exception {
        // Reject base-table [pk, sk] when querying GSI on gsiPk
        DynamoDbQueryPartitionConfiguration badGsiNoPk = new DynamoDbQueryPartitionConfiguration(
            Optional.of("orders"),
            Optional.of("gsi-status"),
            Map.of("gsiPk", "APPROVED"),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(true),
            Optional.of(false),
            List.of("pk", "sk"),
            Optional.empty());
        assertThrows(IllegalArgumentException.class,
            () -> DynamoDbQueryPlan.fromQueryPartition("q1", badGsiNoPk));

        // Reject non-index tiebreaker when GSI sortCondition names gsiSk
        DynamoDbQueryPartitionConfiguration badGsiExtraAttr = new DynamoDbQueryPartitionConfiguration(
            Optional.of("orders"),
            Optional.of("gsi-status"),
            Map.of("gsiPk", "APPROVED"),
            Optional.of(Map.of("gsiSk", new DynamoDbPredicate("beginsWith", List.of("2026-")))),
            Optional.empty(),
            Optional.empty(),
            Optional.of(true),
            Optional.of(false),
            List.of("gsiPk", "gsiSk", "sk"),
            Optional.empty());
        assertThrows(IllegalArgumentException.class,
            () -> DynamoDbQueryPlan.fromQueryPartition("q2", badGsiExtraAttr));

        // Valid GSI uniqueBy referencing index keys passes
        DynamoDbQueryPartitionConfiguration validGsi = new DynamoDbQueryPartitionConfiguration(
            Optional.of("orders"),
            Optional.of("gsi-status"),
            Map.of("gsiPk", "APPROVED"),
            Optional.of(Map.of("gsiSk", new DynamoDbPredicate("beginsWith", List.of("2026-")))),
            Optional.empty(),
            Optional.empty(),
            Optional.of(true),
            Optional.of(false),
            List.of("gsiPk", "gsiSk"),
            Optional.empty());
        DynamoDbQueryPlan.fromQueryPartition("q3", validGsi);

        // Runtime OrderingGuard rejects missing, NUL, and non-scalar (Map/List) uniqueBy values
        DynamoDbQueryPlan.OrderingGuard guard = new DynamoDbQueryPlan.OrderingGuard(List.of("pk", "sk"));
        assertThrows(IllegalStateException.class, () -> guard.validateNext(
            Map.of("pk", AttributeValue.fromS("p1"))));
        assertThrows(IllegalStateException.class, () -> guard.validateNext(
            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromNul(true))));
        assertThrows(IllegalStateException.class, () -> guard.validateNext(
            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromM(Map.of("a", AttributeValue.fromS("b"))))));
        assertThrows(IllegalStateException.class, () -> guard.validateNext(
            Map.of("pk", AttributeValue.fromS("p1"), "sk", AttributeValue.fromL(List.of(AttributeValue.fromS("a"))))));

        // get.item includes lookup key in ProjectionExpression so an item with all optional fields absent is Found
        DynamoDbGetItemConfiguration optCfg = new DynamoDbGetItemConfiguration(
            Optional.of("orders"),
            Map.of("pk", "ord#1", "sk", "ord#1"),
            Optional.of(Map.of("memo", "details.memo")),
            Optional.of(true));
        DynamoDbQueryPlan plan = DynamoDbQueryPlan.fromGetItem("g1", optCfg);
        GetItemRequest req = plan.buildGetItemRequest("orders", Map.of(), OptionalOnlyView.class);
        assertTrue(req.expressionAttributeNames().containsValue("pk"),
            "ProjectionExpression must include lookup key to preserve item existence");
        assertTrue(req.expressionAttributeNames().containsValue("details"));
        assertTrue(req.expressionAttributeNames().containsValue("memo"));

        DynamoDbAsyncClient existenceClient = new StubDynamoDbAsyncClient() {
            @Override
            public CompletableFuture<GetItemResponse> getItem(GetItemRequest request) {
                // Item exists in table, details.memo is absent, lookup key pk is returned
                return CompletableFuture.completedFuture(GetItemResponse.builder()
                    .item(Map.of("pk", AttributeValue.fromS("ord#1")))
                    .build());
            }
        };
        QueryOutcome<Object> outcome = getItemOp(DynamoDbQueryConnector.forClient(existenceClient, Optional.empty()))
            .query(new QueryInvocation<>(Map.of(), optCfg, cast(OptionalOnlyView.class), ConnectorExecutionContext.empty()))
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(new OptionalOnlyView(Optional.empty()),
            assertInstanceOf(QueryOutcome.Found.class, outcome).output());
    }

    // CON-04: UTF-8 between, unsigned binary between, binary beginsWith, and numeric between
    @Test
    void betweenAndBeginsWithEnforceDynamoDbUtf8UnsignedBinaryAndNumericOrder() {
        // U+E000 (UTF-8: EE 80 80) < U+10000 (UTF-8: F0 90 80 80), even though UTF-16 reverses them!
        String uE000 = "\uE000";
        String u10000 = "\uD800\uDC00";
        DynamoDbQueryPlan utf8Plan = DynamoDbQueryPlan.fromQueryPartition("utf8",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl_1"),
                Optional.empty(),
                Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("between", List.of("input.low", "input.high")))),
                Optional.empty(),
                Optional.empty(),
                Optional.of(true),
                Optional.of(false),
                List.of("pk", "sk"),
                Optional.empty()));
        QueryRequest validUtf8 = utf8Plan.buildQueryRequest("tbl_1", new StringBoundsInput(uE000, u10000), SimpleRow.class);
        assertTrue(validUtf8.keyConditionExpression().contains("BETWEEN"));
        assertThrows(IllegalArgumentException.class,
            () -> utf8Plan.buildQueryRequest("tbl_1", new StringBoundsInput(u10000, uE000), SimpleRow.class));

        // Unsigned binary between: [0x7F] < [0x80]
        DynamoDbQueryPlan binBetweenPlan = DynamoDbQueryPlan.fromQueryPartition("bin-between",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl_1"),
                Optional.empty(),
                Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("between", List.of("input.low", "input.high")))),
                Optional.empty(),
                Optional.empty(),
                Optional.of(true),
                Optional.of(false),
                List.of("pk", "sk"),
                Optional.empty()));
        QueryRequest validBin = binBetweenPlan.buildQueryRequest(
            "tbl_1", new BinaryInput(new byte[0], new byte[] { 0x7F }, new byte[] { (byte) 0x80 }), SimpleRow.class);
        assertTrue(validBin.keyConditionExpression().contains("BETWEEN"));
        assertThrows(IllegalArgumentException.class, () -> binBetweenPlan.buildQueryRequest(
            "tbl_1", new BinaryInput(new byte[0], new byte[] { (byte) 0x80 }, new byte[] { 0x7F }), SimpleRow.class));

        // Binary beginsWith accepts byte[] and rejects numeric values
        DynamoDbQueryPlan binBeginsPlan = DynamoDbQueryPlan.fromQueryPartition("bin-begins",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl_1"),
                Optional.empty(),
                Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("beginsWith", List.of("input.prefix")))),
                Optional.empty(),
                Optional.empty(),
                Optional.of(true),
                Optional.of(false),
                List.of("pk", "sk"),
                Optional.empty()));
        byte[] prefixBytes = new byte[] { (byte) 0x80, 0x00 };
        QueryRequest binBeginsReq = binBeginsPlan.buildQueryRequest(
            "tbl_1", new BinaryInput(prefixBytes, new byte[0], new byte[0]), SimpleRow.class);
        assertTrue(binBeginsReq.keyConditionExpression().contains("begins_with("));
        assertArrayEquals(prefixBytes, binBeginsReq.expressionAttributeValues().get(":v1").b().asByteArray());

        DynamoDbQueryPlan badBeginsPlan = DynamoDbQueryPlan.fromQueryPartition("num-begins",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl_1"),
                Optional.empty(),
                Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("beginsWith", List.of(42)))),
                Optional.empty(),
                Optional.empty(),
                Optional.of(true),
                Optional.of(false),
                List.of("pk", "sk"),
                Optional.empty()));
        assertThrows(IllegalArgumentException.class,
            () -> badBeginsPlan.buildQueryRequest("tbl_1", Map.of(), SimpleRow.class));

        // Numeric between uses numeric order (9 < 10), not lexicographic
        DynamoDbQueryPlan numBetween = DynamoDbQueryPlan.fromQueryPartition("num-between",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl_1"),
                Optional.empty(),
                Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("between", List.of(9, 10)))),
                Optional.empty(),
                Optional.empty(),
                Optional.of(true),
                Optional.of(false),
                List.of("pk", "sk"),
                Optional.empty()));
        assertTrue(numBetween.buildQueryRequest("tbl_1", Map.of(), SimpleRow.class)
            .keyConditionExpression().contains("BETWEEN"));

        DynamoDbQueryPlan badNumBetween = DynamoDbQueryPlan.fromQueryPartition("bad-num-between",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl_1"),
                Optional.empty(),
                Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("between", List.of(10, 2)))),
                Optional.empty(),
                Optional.empty(),
                Optional.of(true),
                Optional.of(false),
                List.of("pk", "sk"),
                Optional.empty()));
        assertThrows(IllegalArgumentException.class,
            () -> badNumBetween.buildQueryRequest("tbl_1", Map.of(), SimpleRow.class));
    }

    // CON-05: NUL handling inside List/Set/Map and primitives
    @Test
    void nulElementHandlingInCollectionsMapsAndPrimitives() {
        AttributeValue nul = AttributeValue.fromNul(true);
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("items", AttributeValue.fromL(List.of(AttributeValue.fromS("a"), nul))),
            ListOfStringRow.class, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("items", AttributeValue.fromL(List.of(nul))),
            SetOfStringRow.class, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("labels", AttributeValue.fromM(Map.of("k", nul))),
            MapOfStringRow.class, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("count", nul),
            PrimitiveRow.class, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of(),
            PrimitiveRow.class, Map.of()));

        OptionalCollectionRow projected = DynamoDbItemProjector.project(
            Map.of(
                "optList", AttributeValue.fromL(List.of(AttributeValue.fromS("x"), nul)),
                "optSet", AttributeValue.fromL(List.of(nul)),
                "optMap", AttributeValue.fromM(Map.of("present", AttributeValue.fromS("y"), "missing", nul)),
                "rawAttrs", AttributeValue.fromL(List.of(nul))),
            OptionalCollectionRow.class,
            Map.of());
        assertEquals(List.of(Optional.of("x"), Optional.empty()), projected.optList());
        assertEquals(Set.of(Optional.empty()), projected.optSet());
        assertEquals(Optional.empty(), projected.optMap().get("missing"));
        assertTrue(Boolean.TRUE.equals(projected.rawAttrs().getFirst().nul()));
    }

    // CON-06: defaultTable validation and persistence.dynamodb.table-prefix fallback semantics
    @Test
    void defaultTableValidationAndTablePrefixFallback() throws Exception {
        DynamoDbAsyncClient stub = new StubDynamoDbAsyncClient();
        assertThrows(IllegalArgumentException.class,
            () -> DynamoDbQueryConnector.forClient(stub, Optional.of("bad!table")));

        AtomicReference<String> observedTable = new AtomicReference<>();
        DynamoDbAsyncClient capturingClient = new StubDynamoDbAsyncClient() {
            @Override
            public CompletableFuture<GetItemResponse> getItem(GetItemRequest request) {
                observedTable.set(request.tableName());
                return CompletableFuture.completedFuture(GetItemResponse.builder().build());
            }
        };

        String prevTable = System.getProperty("persistence.dynamodb.table");
        String prevPrefix = System.getProperty("persistence.dynamodb.table-prefix");
        try {
            System.setProperty("persistence.dynamodb.table", "snapshots");
            System.setProperty("persistence.dynamodb.table-prefix", "prod_");

            DynamoDbQueryConnector connector = DynamoDbQueryConnector.forClient(capturingClient, Optional.empty());
            QueryOperation<Object, DynamoDbGetItemConfiguration, Object> op = getItemOp(connector);

            // Fallback applies persistence.dynamodb.table-prefix + persistence.dynamodb.table
            DynamoDbGetItemConfiguration fallbackCfg = new DynamoDbGetItemConfiguration(
                Optional.empty(), Map.of("pk", "k1"), Optional.empty(), Optional.empty());
            op.query(new QueryInvocation<>(Map.of(), fallbackCfg, cast(SimpleRow.class), ConnectorExecutionContext.empty()))
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals("prod_snapshots", observedTable.get());

            // Explicit config.table is literal and does NOT prepend table-prefix
            DynamoDbGetItemConfiguration explicitCfg = new DynamoDbGetItemConfiguration(
                Optional.of("explicit_orders"), Map.of("pk", "k1"), Optional.empty(), Optional.empty());
            op.query(new QueryInvocation<>(Map.of(), explicitCfg, cast(SimpleRow.class), ConnectorExecutionContext.empty()))
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals("explicit_orders", observedTable.get());
        } finally {
            restoreProp("persistence.dynamodb.table", prevTable);
            restoreProp("persistence.dynamodb.table-prefix", prevPrefix);
        }
    }

    // CON-07: Numeric precision & overflow/underflow boundaries
    @Test
    void numericPrecisionAndOverflowUnderflowBoundaries() {
        BigInteger thirtyDigit = new BigInteger("123456789012345678901234567890");
        BigIntRow projected = DynamoDbItemProjector.project(
            Map.of("huge", AttributeValue.fromN(thirtyDigit.toString())),
            BigIntRow.class, Map.of());
        assertEquals(thirtyDigit, projected.huge());

        // Predicate binding for BigInteger preserves exact 30-digit string
        DynamoDbQueryPlan bigIntPlan = DynamoDbQueryPlan.fromQueryPartition("bi",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("tbl_1"),
                Optional.empty(),
                Map.of("pk", "p1"),
                Optional.empty(),
                Optional.of(Map.of("huge", new DynamoDbPredicate("gte", List.of("input.threshold")))),
                Optional.empty(),
                Optional.of(true),
                Optional.of(false),
                List.of("pk"),
                Optional.empty()));
        QueryRequest req = bigIntPlan.buildQueryRequest("tbl_1", new BigIntInput(thirtyDigit), BigIntRow.class);
        assertEquals(thirtyDigit.toString(), req.expressionAttributeValues().get(":v1").n());

        // Fractional decimal rejected for BigInteger / int
        assertThrows(ArithmeticException.class, () -> DynamoDbItemProjector.project(
            Map.of("huge", AttributeValue.fromN("12.5")), BigIntRow.class, Map.of()));
        assertThrows(ArithmeticException.class, () -> DynamoDbItemProjector.project(
            Map.of("count", AttributeValue.fromN("12.5")), PrimitiveRow.class, Map.of()));

        // Float & Double overflow and non-zero underflow rejected; exact zero allowed
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("value", AttributeValue.fromN("1e125")), FloatRow.class, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("value", AttributeValue.fromN("1e-130")), FloatRow.class, Map.of()));
        assertEquals(0.0f, DynamoDbItemProjector.project(
            Map.of("value", AttributeValue.fromN("0")), FloatRow.class, Map.of()).value());

        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("value", AttributeValue.fromN("1e400")), DoubleRow.class, Map.of()));
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("value", AttributeValue.fromN("1e-400")), DoubleRow.class, Map.of()));
        assertEquals(0.0d, DynamoDbItemProjector.project(
            Map.of("value", AttributeValue.fromN("0.0")), DoubleRow.class, Map.of()).value());
    }

    // CON-08: Arbitrary map keys, wildcard projections, and cross-package package-private input records
    @Test
    void arbitraryMapKeysWildcardsAndCrossPackagePackagePrivateInputs() {
        UUID u1 = UUID.randomUUID();
        Map<String, AttributeValue> strangeKeys = Map.of(
            "user.email", AttributeValue.fromS("a@b.c"),
            "*", AttributeValue.fromS("star"),
            "#status", AttributeValue.fromS("ok"),
            "", AttributeValue.fromS("empty"));

        WildcardAndRawMapRow row = DynamoDbItemProjector.project(
            Map.of(
                "wildcardMap", AttributeValue.fromM(strangeKeys),
                "rawMap", AttributeValue.fromM(strangeKeys),
                "boundedUuids", AttributeValue.fromL(List.of(AttributeValue.fromS(u1.toString())))),
            WildcardAndRawMapRow.class,
            Map.of());
        assertEquals("a@b.c", row.wildcardMap().get("user.email"));
        assertEquals("star", row.wildcardMap().get("*"));
        assertEquals("ok", row.wildcardMap().get("#status"));
        assertEquals("empty", row.wildcardMap().get(""));
        assertEquals("a@b.c", row.rawMap().get("user.email"));
        assertEquals(List.of(u1), row.boundedUuids());

        // Lower-bounded wildcard rejected cleanly
        assertThrows(IllegalArgumentException.class, () -> DynamoDbItemProjector.project(
            Map.of("items", AttributeValue.fromL(List.of(AttributeValue.fromS("a")))),
            LowerBoundedWildcardRow.class,
            Map.of()));

        // Cross-package package-private input record binds cleanly via trySetAccessible()
        Object foreignInput = PackagePrivateInputFixture.create("pk#foreign", "sk#foreign");
        DynamoDbQueryPlan plan = DynamoDbQueryPlan.fromGetItem("pkg-private",
            new DynamoDbGetItemConfiguration(
                Optional.of("orders"),
                Map.of("pk", "input.pk", "sk", "input.sk"),
                Optional.empty(),
                Optional.empty()));
        GetItemRequest req = plan.buildGetItemRequest("orders", foreignInput, SimpleRow.class);
        assertEquals("pk#foreign", req.key().get("pk").s());
        assertEquals("sk#foreign", req.key().get("sk").s());
    }

    // CON-09: IN 100/101 cap, sortCondition operator & BOOL rejections, get.item key arity, error classification
    @Test
    void predicateCapsKeyArityAndErrorClassification() {
        List<Object> hundred = IntStream.range(0, 100).mapToObj(i -> (Object) ("v" + i)).toList();
        List<Object> hundredOne = IntStream.range(0, 101).mapToObj(i -> (Object) ("v" + i)).toList();

        DynamoDbQueryPlan in100 = DynamoDbQueryPlan.fromQueryPartition("in100",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("orders"), Optional.empty(), Map.of("pk", "p1"), Optional.empty(),
                Optional.of(Map.of("status", new DynamoDbPredicate("in", hundred))),
                Optional.empty(), Optional.of(true), Optional.of(false), List.of("pk"), Optional.empty()));
        assertTrue(in100.buildQueryRequest("orders", Map.of(), SimpleRow.class).filterExpression().contains(" IN ("));

        DynamoDbQueryPlan in101 = DynamoDbQueryPlan.fromQueryPartition("in101",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("orders"), Optional.empty(), Map.of("pk", "p1"), Optional.empty(),
                Optional.of(Map.of("status", new DynamoDbPredicate("in", hundredOne))),
                Optional.empty(), Optional.of(true), Optional.of(false), List.of("pk"), Optional.empty()));
        assertThrows(IllegalArgumentException.class,
            () -> in101.buildQueryRequest("orders", Map.of(), SimpleRow.class));

        // sortCondition rejects non-key operators and BOOL scalars
        for (String op : List.of("ne", "in", "contains", "exists", "isNull")) {
            List<Object> vals = ("exists".equals(op) || "isNull".equals(op)) ? List.of(true) : List.of("x");
            assertThrows(IllegalArgumentException.class, () -> DynamoDbQueryPlan.fromQueryPartition("bad-op",
                new DynamoDbQueryPartitionConfiguration(
                    Optional.of("orders"), Optional.empty(), Map.of("pk", "p1"),
                    Optional.of(Map.of("sk", new DynamoDbPredicate(op, vals))),
                    Optional.empty(), Optional.empty(), Optional.of(true), Optional.of(false),
                    List.of("pk", "sk"), Optional.empty())));
        }
        DynamoDbQueryPlan boolSortPlan = DynamoDbQueryPlan.fromQueryPartition("bool-sk",
            new DynamoDbQueryPartitionConfiguration(
                Optional.of("orders"), Optional.empty(), Map.of("pk", "p1"),
                Optional.of(Map.of("sk", new DynamoDbPredicate("eq", List.of(true)))),
                Optional.empty(), Optional.empty(), Optional.of(true), Optional.of(false),
                List.of("pk", "sk"), Optional.empty()));
        assertThrows(IllegalArgumentException.class,
            () -> boolSortPlan.buildQueryRequest("orders", Map.of(), SimpleRow.class));

        // get.item rejects 0 keys or 3 keys
        assertThrows(IllegalArgumentException.class, () -> DynamoDbQueryPlan.fromGetItem("k0",
            new DynamoDbGetItemConfiguration(Optional.of("orders"), Map.of(), Optional.empty(), Optional.empty())));
        assertThrows(IllegalArgumentException.class, () -> DynamoDbQueryPlan.fromGetItem("k3",
            new DynamoDbGetItemConfiguration(
                Optional.of("orders"),
                Map.of("pk", "a", "sk", "b", "extra", "c"),
                Optional.empty(),
                Optional.empty())));

        // CompletionException-wrapped error classification
        AwsServiceException accessDenied = DynamoDbException.builder()
            .statusCode(400)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDeniedException").build())
            .build();
        assertInstanceOf(QueryOutcome.AuthenticationRequired.class,
            DynamoDbQueryConnector.classifyOutcome("q", null, new CompletionException(accessDenied)));

        AwsServiceException http403 = DynamoDbException.builder().statusCode(403).build();
        assertInstanceOf(QueryOutcome.AuthenticationRequired.class,
            DynamoDbQueryConnector.classifyOutcome("q", null, new CompletionException(http403)));

        AwsServiceException throttled = DynamoDbException.builder()
            .statusCode(400)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("ThrottlingException").build())
            .build();
        assertInstanceOf(QueryOutcome.TemporarilyUnavailable.class,
            DynamoDbQueryConnector.classifyOutcome("q", null, new CompletionException(throttled)));

        assertInstanceOf(QueryOutcome.TemporarilyUnavailable.class,
            DynamoDbQueryConnector.classifyOutcome("q", null,
                new CompletionException(new io.smallrye.mutiny.TimeoutException())));

        AwsServiceException validation = DynamoDbException.builder()
            .statusCode(400)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("ValidationException").build())
            .build();
        assertInstanceOf(QueryOutcome.TerminalFailure.class,
            DynamoDbQueryConnector.classifyOutcome("q", null, new CompletionException(validation)));

        // Non-blocking contract check
        DynamoDbQueryConnector connector = DynamoDbQueryConnector.forClient(new StubDynamoDbAsyncClient(), Optional.empty());
        assertFalse(getItemOp(connector) instanceof org.pipelineframework.connector.BlockingOperation);
        assertFalse(queryPartitionOp(connector) instanceof org.pipelineframework.connector.BlockingOperation);
    }

    private static void restoreProp(String key, String previous) {
        if (previous == null) {
            System.clearProperty(key);
        } else {
            System.setProperty(key, previous);
        }
    }

    @SuppressWarnings("unchecked")
    private static QueryOperation<Object, DynamoDbGetItemConfiguration, Object> getItemOp(
        DynamoDbQueryConnector connector
    ) {
        return (QueryOperation<Object, DynamoDbGetItemConfiguration, Object>) connector.operations().stream()
            .filter(op -> "get.item".equals(op.id()))
            .findFirst()
            .orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private static StreamingQueryOperation<Object, DynamoDbQueryPartitionConfiguration, Object> queryPartitionOp(
        DynamoDbQueryConnector connector
    ) {
        return (StreamingQueryOperation<Object, DynamoDbQueryPartitionConfiguration, Object>) connector.operations()
            .stream()
            .filter(op -> "query.partition".equals(op.id()))
            .findFirst()
            .orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private static Class<Object> cast(Class<?> type) {
        return (Class<Object>) type;
    }

    private static class StubDynamoDbAsyncClient implements DynamoDbAsyncClient {
        @Override
        public String serviceName() {
            return "dynamodb";
        }

        @Override
        public void close() {
        }
    }
}
