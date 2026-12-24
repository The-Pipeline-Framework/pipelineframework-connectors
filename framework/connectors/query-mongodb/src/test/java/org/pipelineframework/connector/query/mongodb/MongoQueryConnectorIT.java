package org.pipelineframework.connector.query.mongodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.quarkus.mongodb.impl.ReactiveMongoClientImpl;
import io.quarkus.mongodb.reactive.ReactiveMongoClient;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.BlockingOperation;
import org.pipelineframework.connector.ConnectorBindingDefinition;
import org.pipelineframework.connector.ConnectorBindingName;
import org.pipelineframework.connector.ConnectorBindingRegistry;
import org.pipelineframework.connector.ConnectorConfigurationDocument;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorOperationIdentity;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorProviderLease;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.connector.QueryCapabilities;
import org.pipelineframework.connector.QueryInvocation;
import org.pipelineframework.connector.QueryOperation;
import org.pipelineframework.connector.QueryOutcome;
import org.pipelineframework.connector.QueryStream;
import org.pipelineframework.connector.StreamingQueryOperation;
import org.pipelineframework.execution.PipelineExecutionContext;
import org.pipelineframework.execution.PipelineExecutionContextHolder;
import org.pipelineframework.mapper.Mapper;
import org.pipelineframework.query.InMemoryQueryCaptureStore;
import org.pipelineframework.query.NativeQuerySelector;
import org.pipelineframework.query.QueryStepDescriptor;
import org.pipelineframework.query.QueryStepSupport;
import org.testcontainers.mongodb.MongoDBContainer;

/**
 * Live MongoDB 7 integration tests for {@link MongoQueryConnector} covering unary {@code find.one},
 * cursor-backed streaming {@code find.many}, ADR-0016 {@code exists}/{@code isNull} semantics,
 * backpressure/cancellation, ordering guards, and end-to-end Query capture/replay via
 * {@link QueryStepSupport} (ADR-0104).
 */
class MongoQueryConnectorIT {
    private static final String DATABASE = "tpf_query_it";
    private static final String COLLECTION = "customer_risks";
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private static MongoDBContainer mongo;
    private static MongoClient driverClient;
    private static ReactiveMongoClient reactiveClient;
    private static MongoQueryConnector connector;

    @BeforeAll
    static void startMongo() {
        mongo = new MongoDBContainer("mongo:7.0");
        mongo.start();
        driverClient = MongoClients.create(mongo.getConnectionString());
        reactiveClient = new ReactiveMongoClientImpl(driverClient);
        connector = MongoQueryConnector.forClient(reactiveClient, Optional.of(DATABASE));
    }

    @AfterAll
    static void stopMongo() {
        if (driverClient != null) {
            driverClient.close();
        }
        if (mongo != null) {
            mongo.stop();
        }
    }

    @BeforeEach
    void cleanCollection() {
        reactiveClient.getDatabase(DATABASE).getCollection(COLLECTION).drop().await().atMost(TIMEOUT);
    }

    @AfterEach
    void clearContext() {
        PipelineExecutionContextHolder.clear();
    }

    @Test
    void findOneSupportsDottedPredicatesBetweenPrefixContainsExistsIsNullAndProjection() throws Exception {
        Instant now = Instant.parse("2026-04-12T08:00:00Z");
        insertDocuments(
            new Document("_id", "rec-1")
                .append("customerId", "cust-1")
                .append("score", 92)
                .append("exposure", new Decimal128(new BigDecimal("12500.50")))
                .append("profile", new Document("tier", "ENTERPRISE").append("region", "EU-WEST"))
                .append("tags", List.of("vip", "regulated"))
                .append("notes", "primary")
                .append("deletedAt", null)
                .append("updatedAt", java.util.Date.from(now)),
            new Document("_id", "rec-2")
                .append("customerId", "cust-2")
                .append("score", 55)
                .append("exposure", new Decimal128(new BigDecimal("400.00")))
                .append("profile", new Document("tier", "STANDARD").append("region", "US-EAST"))
                .append("tags", List.of("standard"))
                .append("updatedAt", java.util.Date.from(now)));

        QueryOperation<Object, MongoFindOneConfiguration, Object> findOne = findOneOperation();
        assertFalse(findOne instanceof BlockingOperation);

        // ADR-0016: deletedAt is explicitly BSON null on rec-1 and absent on rec-2
        Map<String, MongoPredicate> where = new LinkedHashMap<>();
        where.put("customerId", new MongoPredicate("eq", List.of("input.customerId")));
        where.put("score", new MongoPredicate("between", List.of(80, 100)));
        where.put("profile.region", new MongoPredicate("prefix", List.of("EU-")));
        where.put("tags", new MongoPredicate("contains", List.of("regulated")));
        where.put("notes", new MongoPredicate("exists", List.of(true)));
        where.put("deletedAt", new MongoPredicate("isNull", List.of(true)));

        MongoFindOneConfiguration config = new MongoFindOneConfiguration(
            COLLECTION,
            Optional.empty(),
            where,
            Optional.of(Map.of(
                "id", "_id",
                "customerId", "customerId",
                "tier", "profile.tier",
                "score", "score",
                "exposure", "exposure",
                "notes", "notes")),
            Optional.empty(),
            Optional.empty(),
            Optional.of("single"));

        QueryOutcome<Object> outcome = findOne.query(new QueryInvocation<>(
            new CustomerLookup("cust-1"),
            config,
            cast(CustomerRiskView.class),
            ConnectorExecutionContext.empty())).toCompletableFuture().get(15, TimeUnit.SECONDS);

        CustomerRiskView found = (CustomerRiskView) assertInstanceOf(QueryOutcome.Found.class, outcome).output();
        assertEquals(
            new CustomerRiskView(
                "rec-1", "cust-1", "ENTERPRISE", 92, new BigDecimal("12500.50"), Optional.of("primary")),
            found);

        // Absent field must NOT match isNull: true (ADR-0016)
        MongoFindOneConfiguration absentIsNullConfig = new MongoFindOneConfiguration(
            COLLECTION,
            Optional.empty(),
            Map.of(
                "customerId", new MongoPredicate("eq", List.of("cust-2")),
                "deletedAt", new MongoPredicate("isNull", List.of(true))),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of("single"));
        QueryOutcome<Object> absentOutcome = findOne.query(new QueryInvocation<>(
            new CustomerLookup("cust-2"),
            absentIsNullConfig,
            cast(Document.class),
            ConnectorExecutionContext.empty())).toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertInstanceOf(QueryOutcome.NotFound.class, absentOutcome);

        // Absent field DOES match exists: false
        MongoFindOneConfiguration absentExistsConfig = new MongoFindOneConfiguration(
            COLLECTION,
            Optional.empty(),
            Map.of(
                "customerId", new MongoPredicate("eq", List.of("cust-2")),
                "deletedAt", new MongoPredicate("exists", List.of(false))),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of("single"));
        QueryOutcome<Object> existsFalseOutcome = findOne.query(new QueryInvocation<>(
            new CustomerLookup("cust-2"),
            absentExistsConfig,
            cast(Document.class),
            ConnectorExecutionContext.empty())).toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals("rec-2", ((Document) assertInstanceOf(QueryOutcome.Found.class, existsFalseOutcome).output()).getString("_id"));
    }

    @Test
    void findOneHandlesNotFoundMultipleResultsAndOrderByLimitOne() throws Exception {
        insertDocuments(
            new Document("_id", "dup-1").append("customerId", "dup").append("score", 40)
                .append("exposure", new Decimal128(new BigDecimal("10.00")))
                .append("profile", new Document("tier", "LOW")),
            new Document("_id", "dup-2").append("customerId", "dup").append("score", 95)
                .append("exposure", new Decimal128(new BigDecimal("99.00")))
                .append("profile", new Document("tier", "HIGH")));

        QueryOperation<Object, MongoFindOneConfiguration, Object> findOne = findOneOperation();

        MongoFindOneConfiguration unbounded = new MongoFindOneConfiguration(
            COLLECTION,
            Optional.empty(),
            Map.of("customerId", new MongoPredicate("eq", List.of("input.customerId"))),
            Optional.of(Map.of(
                "id", "_id",
                "customerId", "customerId",
                "tier", "profile.tier",
                "score", "score",
                "exposure", "exposure")),
            Optional.empty(),
            Optional.empty(),
            Optional.of("single"));

        QueryOutcome<Object> missing = findOne.query(new QueryInvocation<>(
            new CustomerLookup("missing"), unbounded, cast(CustomerRiskView.class), ConnectorExecutionContext.empty()))
            .toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals("not-found", assertInstanceOf(QueryOutcome.NotFound.class, missing).code());

        QueryOutcome<Object> multiple = findOne.query(new QueryInvocation<>(
            new CustomerLookup("dup"), unbounded, cast(CustomerRiskView.class), ConnectorExecutionContext.empty()))
            .toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals("multiple-results", assertInstanceOf(QueryOutcome.TerminalFailure.class, multiple).code());

        // With orderBy + limit: 1, highest score wins deterministically
        Map<String, String> orderBy = new LinkedHashMap<>();
        orderBy.put("score", "desc");
        orderBy.put("_id", "asc");
        MongoFindOneConfiguration topOne = new MongoFindOneConfiguration(
            COLLECTION,
            Optional.empty(),
            Map.of("customerId", new MongoPredicate("eq", List.of("input.customerId"))),
            Optional.of(Map.of(
                "id", "_id",
                "customerId", "customerId",
                "tier", "profile.tier",
                "score", "score",
                "exposure", "exposure")),
            Optional.of(orderBy),
            Optional.of(1),
            Optional.of("single"));
        QueryOutcome<Object> best = findOne.query(new QueryInvocation<>(
            new CustomerLookup("dup"), topOne, cast(CustomerRiskView.class), ConnectorExecutionContext.empty()))
            .toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals(
            new CustomerRiskView("dup-2", "dup", "HIGH", 95, new BigDecimal("99.00"), Optional.empty()),
            assertInstanceOf(QueryOutcome.Found.class, best).output());
    }

    @Test
    void findManyStreamsWithBackpressureCancellationAndOrderingGuard() throws Exception {
        insertDocuments(
            new Document("_id", "r-3").append("customerId", "batch").append("score", 90)
                .append("exposure", new Decimal128(new BigDecimal("30.00")))
                .append("profile", new Document("tier", "HIGH")),
            new Document("_id", "r-1").append("customerId", "batch").append("score", 40)
                .append("exposure", new Decimal128(new BigDecimal("10.00")))
                .append("profile", new Document("tier", "LOW")),
            new Document("_id", "r-2").append("customerId", "batch").append("score", 70)
                .append("exposure", new Decimal128(new BigDecimal("20.00")))
                .append("profile", new Document("tier", "MEDIUM")));

        StreamingQueryOperation<Object, MongoFindManyConfiguration, Object> findMany = findManyOperation();
        assertFalse(findMany instanceof BlockingOperation);

        Map<String, String> orderBy = new LinkedHashMap<>();
        orderBy.put("score", "asc");
        orderBy.put("_id", "asc");

        MongoFindManyConfiguration config = new MongoFindManyConfiguration(
            COLLECTION,
            Optional.empty(),
            Map.of("customerId", new MongoPredicate("eq", List.of("input.customerId"))),
            Optional.of(Map.of(
                "id", "_id",
                "customerId", "customerId",
                "tier", "profile.tier",
                "score", "score",
                "exposure", "exposure")),
            orderBy,
            List.of("_id"),
            Optional.empty());

        // Demand one item at a time and cancel after 2 items
        QueryStream<Object> stream = findMany.query(new QueryInvocation<>(
            new CustomerLookup("batch"), config, cast(CustomerRiskView.class), ConnectorExecutionContext.empty()));

        List<Object> received = new ArrayList<>();
        CompletableFuture<Void> cancelledAfterTwo = new CompletableFuture<>();
        stream.rows().subscribe(new Flow.Subscriber<>() {
            private Flow.Subscription subscription;

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                this.subscription = subscription;
                subscription.request(1);
            }

            @Override
            public void onNext(Object item) {
                received.add(item);
                if (received.size() == 2) {
                    subscription.cancel();
                    cancelledAfterTwo.complete(null);
                } else {
                    subscription.request(1);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                cancelledAfterTwo.completeExceptionally(throwable);
            }

            @Override
            public void onComplete() {
                cancelledAfterTwo.complete(null);
            }
        });

        cancelledAfterTwo.get(15, TimeUnit.SECONDS);
        stream.termination().toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals(
            List.of(
                new CustomerRiskView("r-1", "batch", "LOW", 40, new BigDecimal("10.00"), Optional.empty()),
                new CustomerRiskView("r-2", "batch", "MEDIUM", 70, new BigDecimal("20.00"), Optional.empty())),
            received);

        // OrderingGuard rejects duplicate ordering tuple when uniqueBy is non-unique (e.g. score only)
        insertDocuments(
            new Document("_id", "dup-score-1").append("customerId", "tie").append("score", 50)
                .append("exposure", new Decimal128(new BigDecimal("1.00")))
                .append("profile", new Document("tier", "A")),
            new Document("_id", "dup-score-2").append("customerId", "tie").append("score", 50)
                .append("exposure", new Decimal128(new BigDecimal("2.00")))
                .append("profile", new Document("tier", "B")));

        MongoFindManyConfiguration nonUnique = new MongoFindManyConfiguration(
            COLLECTION,
            Optional.empty(),
            Map.of("customerId", new MongoPredicate("eq", List.of("tie"))),
            Optional.of(Map.of(
                "id", "_id",
                "customerId", "customerId",
                "tier", "profile.tier",
                "score", "score",
                "exposure", "exposure")),
            Map.of("score", "asc"),
            List.of("score"),
            Optional.empty());

        QueryStream<Object> failingStream = findMany.query(new QueryInvocation<>(
            new CustomerLookup("tie"), nonUnique, cast(CustomerRiskView.class), ConnectorExecutionContext.empty()));
        assertThrows(
            IllegalStateException.class,
            () -> Multi.createFrom().publisher(failingStream.rows()).collect().asList().await().atMost(TIMEOUT));
        assertThrows(
            java.util.concurrent.ExecutionException.class,
            () -> failingStream.termination().toCompletableFuture().get(15, TimeUnit.SECONDS));
        assertTrue(failingStream.termination().toCompletableFuture().isCompletedExceptionally());
    }

    @Test
    void queryStepSupportCapturesAndReplaysUnaryAndStreamingQueriesAndAbortsPartialFailures() throws Exception {
        insertDocuments(
            new Document("_id", "cap-2").append("customerId", "cap").append("score", 88)
                .append("exposure", new Decimal128(new BigDecimal("880.00")))
                .append("profile", new Document("tier", "HIGH")),
            new Document("_id", "cap-1").append("customerId", "cap").append("score", 33)
                .append("exposure", new Decimal128(new BigDecimal("330.00")))
                .append("profile", new Document("tier", "LOW")));

        ConnectorBindingName bindingName = ConnectorBindingName.of("mongo-store");
        ConnectorBindingRegistry registry = ConnectorBindingRegistry.fromProviders(
            List.of(new ConnectorBindingDefinition(
                bindingName, MongoQueryConnector.PROVIDER_ID, 1, ConnectorConfigurationDocument.empty())),
            List.of(connector),
            prototype -> ConnectorProviderLease.of(connector, () -> { }));
        registry.activate(bindingName, ConnectorRuntimeContext.empty())
            .toCompletableFuture().get(15, TimeUnit.SECONDS);

        InMemoryQueryCaptureStore captureStore = new InMemoryQueryCaptureStore();
        QueryStepSupport support = new QueryStepSupport(List.of(), List.of(captureStore), registry);

        // 1. Unary find.one capture & replay
        Map<String, Object> findOneConfig = new LinkedHashMap<>();
        findOneConfig.put("collection", COLLECTION);
        findOneConfig.put("where", Map.of("_id", Map.of("operator", "eq", "values", List.of("input.customerId"))));
        findOneConfig.put("projection", Map.of(
            "id", "_id",
            "customerId", "customerId",
            "tier", "profile.tier",
            "score", "score",
            "exposure", "exposure"));
        findOneConfig.put("result", "single");

        QueryStepDescriptor unaryDescriptor = QueryStepDescriptor.nativeQuery(
            "LoadMongoRisk",
            CustomerLookup.class.getName(),
            CustomerRiskView.class.getName(),
            "ONE_TO_ONE",
            new NativeQuerySelector(
                bindingName,
                new ConnectorOperationIdentity(
                    MongoQueryConnector.PROVIDER_ID, "find.one", ConnectorOperationKind.QUERY, 1),
                1),
            findOneConfig,
            QueryCapabilities.cacheable(),
            Optional.empty());

        PipelineExecutionContext unaryExec = new PipelineExecutionContext("tenant-a", "mongo-unary-capture", 1);
        PipelineExecutionContextHolder.set(unaryExec);
        CustomerRiskView firstUnary = support
            .queryOneToOne(Uni.createFrom().item(unaryDescriptor), new CustomerLookup("cap-1"), CustomerRiskView.class)
            .await().atMost(TIMEOUT);
        assertEquals("LOW", firstUnary.tier());

        // Mutate MongoDB underneath; replay must return captured value
        reactiveClient.getDatabase(DATABASE).getCollection(COLLECTION).drop().await().atMost(TIMEOUT);
        insertDocuments(new Document("_id", "cap-1").append("customerId", "cap").append("score", 999)
            .append("exposure", new Decimal128(new BigDecimal("1.00")))
            .append("profile", new Document("tier", "MUTATED")));

        CustomerRiskView replayedUnary = support
            .queryOneToOne(Uni.createFrom().item(unaryDescriptor), new CustomerLookup("cap-1"), CustomerRiskView.class)
            .await().atMost(TIMEOUT);
        assertEquals(firstUnary, replayedUnary);

        // 2. Streaming find.many capture & replay
        reactiveClient.getDatabase(DATABASE).getCollection(COLLECTION).drop().await().atMost(TIMEOUT);
        insertDocuments(
            new Document("_id", "cap-2").append("customerId", "cap").append("score", 88)
                .append("exposure", new Decimal128(new BigDecimal("880.00")))
                .append("profile", new Document("tier", "HIGH")),
            new Document("_id", "cap-1").append("customerId", "cap").append("score", 33)
                .append("exposure", new Decimal128(new BigDecimal("330.00")))
                .append("profile", new Document("tier", "LOW")));

        Map<String, String> orderBy = new LinkedHashMap<>();
        orderBy.put("score", "asc");
        orderBy.put("_id", "asc");
        Map<String, Object> findManyConfig = new LinkedHashMap<>();
        findManyConfig.put("collection", COLLECTION);
        findManyConfig.put("where", Map.of("customerId", Map.of("operator", "eq", "values", List.of("input.customerId"))));
        findManyConfig.put("projection", Map.of(
            "id", "_id",
            "customerId", "customerId",
            "tier", "profile.tier",
            "score", "score",
            "exposure", "exposure"));
        findManyConfig.put("orderBy", orderBy);
        findManyConfig.put("uniqueBy", List.of("_id"));

        QueryStepDescriptor streamingDescriptor = QueryStepDescriptor.nativeStreamingQuery(
            "StreamMongoRisks",
            CustomerLookup.class.getName(),
            CustomerRiskView.class.getName(),
            new NativeQuerySelector(
                bindingName,
                new ConnectorOperationIdentity(
                    MongoQueryConnector.PROVIDER_ID, "find.many", ConnectorOperationKind.QUERY, 1),
                1),
            findManyConfig,
            List.of("customerId"));

        PipelineExecutionContext streamExec = new PipelineExecutionContext("tenant-a", "mongo-stream-capture", 2);
        PipelineExecutionContextHolder.set(streamExec);
        List<CustomerRiskView> firstStream = support
            .queryOneToMany(Uni.createFrom().item(streamingDescriptor), new CustomerLookup("cap"), CustomerRiskView.class)
            .collect().asList().await().atMost(TIMEOUT);
        assertEquals(List.of("cap-1", "cap-2"), firstStream.stream().map(CustomerRiskView::id).toList());

        // Mutate collection underneath; replay returns captured sequence
        reactiveClient.getDatabase(DATABASE).getCollection(COLLECTION).drop().await().atMost(TIMEOUT);
        List<CustomerRiskView> replayedStream = support
            .queryOneToMany(Uni.createFrom().item(streamingDescriptor), new CustomerLookup("cap"), CustomerRiskView.class)
            .collect().asList().await().atMost(TIMEOUT);
        assertEquals(firstStream, replayedStream);

        // 3. Partial mid-stream mapping failure aborts staged capture so retry queries MongoDB fresh
        insertDocuments(
            new Document("_id", "p-1").append("customerId", "partial").append("score", 10)
                .append("exposure", new Decimal128(new BigDecimal("10.00")))
                .append("profile", new Document("tier", "ONE")),
            new Document("_id", "p-2").append("customerId", "partial").append("score", 20)
                .append("exposure", new Decimal128(new BigDecimal("20.00")))
                .append("profile", new Document("tier", "TWO")));

        PipelineExecutionContext partialExec = new PipelineExecutionContext("tenant-a", "mongo-partial-abort", 3);
        PipelineExecutionContextHolder.set(partialExec);
        FailOnceOnSecondMapper mapper = new FailOnceOnSecondMapper();

        assertThrows(
            IllegalStateException.class,
            () -> support.queryOneToMany(
                    Uni.createFrom().item(streamingDescriptor),
                    new CustomerLookup("partial"),
                    CustomerRiskView.class,
                    CustomerRiskView.class,
                    mapper)
                .collect().asList().await().atMost(TIMEOUT));

        // Add third document before retry: proves partial prefix was NOT committed to capture store
        insertDocuments(new Document("_id", "p-3").append("customerId", "partial").append("score", 30)
            .append("exposure", new Decimal128(new BigDecimal("30.00")))
            .append("profile", new Document("tier", "THREE")));

        List<CustomerRiskView> retried = support.queryOneToMany(
                Uni.createFrom().item(streamingDescriptor),
                new CustomerLookup("partial"),
                CustomerRiskView.class,
                CustomerRiskView.class,
                mapper)
            .collect().asList().await().atMost(TIMEOUT);
        assertEquals(List.of("p-1", "p-2", "p-3"), retried.stream().map(CustomerRiskView::id).toList());

        registry.stop(ConnectorRuntimeContext.empty()).toCompletableFuture().get(15, TimeUnit.SECONDS);
    }

    private void insertDocuments(Document... docs) {
        reactiveClient.getDatabase(DATABASE).getCollection(COLLECTION)
            .insertMany(List.of(docs)).await().atMost(TIMEOUT);
    }

    @SuppressWarnings("unchecked")
    private QueryOperation<Object, MongoFindOneConfiguration, Object> findOneOperation() {
        return (QueryOperation<Object, MongoFindOneConfiguration, Object>) connector.operations().stream()
            .filter(QueryOperation.class::isInstance)
            .filter(op -> "find.one".equals(op.id()))
            .findFirst()
            .orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private StreamingQueryOperation<Object, MongoFindManyConfiguration, Object> findManyOperation() {
        return (StreamingQueryOperation<Object, MongoFindManyConfiguration, Object>) connector.operations().stream()
            .filter(StreamingQueryOperation.class::isInstance)
            .filter(op -> "find.many".equals(op.id()))
            .findFirst()
            .orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private static Class<Object> cast(Class<?> type) {
        return (Class<Object>) type;
    }

    record CustomerLookup(String customerId) {
    }

    record CustomerRiskView(
        String id,
        String customerId,
        String tier,
        int score,
        BigDecimal exposure,
        Optional<String> notes
    ) {
    }

    static final class FailOnceOnSecondMapper implements Mapper<CustomerRiskView, CustomerRiskView> {
        private final AtomicBoolean armed = new AtomicBoolean(true);

        @Override
        public CustomerRiskView fromExternal(CustomerRiskView external) {
            if ("p-2".equals(external.id()) && armed.compareAndSet(true, false)) {
                throw new IllegalStateException("simulated partial stream failure");
            }
            return external;
        }

        @Override
        public CustomerRiskView toExternal(CustomerRiskView domain) {
            return domain;
        }
    }
}
