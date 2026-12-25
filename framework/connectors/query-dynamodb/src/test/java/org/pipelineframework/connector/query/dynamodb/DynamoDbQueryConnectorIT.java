package org.pipelineframework.connector.query.dynamodb;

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
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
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
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.GlobalSecondaryIndex;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.Projection;
import software.amazon.awssdk.services.dynamodb.model.ProjectionType;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;

/**
 * Live LocalStack DynamoDB integration tests for {@link DynamoDbQueryConnector} covering
 * {@code get.item}, paginated {@code query.partition}, GSI queries, ADR-0016 {@code exists}/
 * {@code isNull} semantics, backpressure/cancellation, {@code OrderingGuard}, and end-to-end
 * Query capture/replay via {@link QueryStepSupport} (ADR-0105).
 */
class DynamoDbQueryConnectorIT {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private static LocalStackContainer localstack;
    private static DynamoDbAsyncClient dynamoClient;
    private static DynamoDbQueryConnector connector;
    private String tableName;

    record KeyLookup(String pk, String sk) {
    }

    record PartitionLookup(String pk, String skPrefix) {
    }

    record OrderView(
        String id,
        String status,
        BigDecimal amount,
        String city,
        Optional<String> memo,
        Optional<Instant> expiresAt
    ) {
    }

    record OptionalOnlyView(Optional<String> memo) {
    }

    record BinaryPrefixLookup(String pk, byte[] binPrefix) {
    }

    @BeforeAll
    static void startLocalStack() {
        localstack = new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
            .withServices("dynamodb");
        localstack.start();
        dynamoClient = DynamoDbAsyncClient.builder()
            .endpointOverride(localstack.getEndpoint())
            .region(Region.of(localstack.getRegion()))
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                localstack.getAccessKey(), localstack.getSecretKey())))
            .build();
        connector = DynamoDbQueryConnector.forClient(dynamoClient, Optional.empty());
    }

    @AfterAll
    static void stopLocalStack() {
        if (dynamoClient != null) {
            dynamoClient.close();
        }
        if (localstack != null) {
            localstack.stop();
        }
    }

    @BeforeEach
    void createFreshTable() {
        tableName = "tpf-query-it-" + UUID.randomUUID().toString().substring(0, 8);
        dynamoClient.createTable(CreateTableRequest.builder()
            .tableName(tableName)
            .billingMode(BillingMode.PAY_PER_REQUEST)
            .attributeDefinitions(
                AttributeDefinition.builder().attributeName("pk").attributeType(ScalarAttributeType.S).build(),
                AttributeDefinition.builder().attributeName("sk").attributeType(ScalarAttributeType.S).build(),
                AttributeDefinition.builder().attributeName("gsiPk").attributeType(ScalarAttributeType.S).build(),
                AttributeDefinition.builder().attributeName("gsiSk").attributeType(ScalarAttributeType.S).build())
            .keySchema(
                KeySchemaElement.builder().attributeName("pk").keyType(KeyType.HASH).build(),
                KeySchemaElement.builder().attributeName("sk").keyType(KeyType.RANGE).build())
            .globalSecondaryIndexes(GlobalSecondaryIndex.builder()
                .indexName("gsi-status")
                .keySchema(
                    KeySchemaElement.builder().attributeName("gsiPk").keyType(KeyType.HASH).build(),
                    KeySchemaElement.builder().attributeName("gsiSk").keyType(KeyType.RANGE).build())
                .projection(Projection.builder().projectionType(ProjectionType.ALL).build())
                .build())
            .build()).join();
        dynamoClient.waiter().waitUntilTableExists(
            DescribeTableRequest.builder().tableName(tableName).build()).join();
    }

    @AfterEach
    void clearContext() {
        PipelineExecutionContextHolder.clear();
    }

    @Test
    void getItemReturnsProjectedSnapshotWithSelfDescribingKeysTtlAndNotFound() throws Exception {
        Instant expiry = Instant.parse("2030-05-01T12:00:00Z");
        putItem(Map.of(
            "pk", AttributeValue.fromS("order_snapshots#ord-1"),
            "sk", AttributeValue.fromS("order_snapshots#ord-1"),
            "_entityType", AttributeValue.fromS("order_snapshots"),
            "id", AttributeValue.fromS("ord-1"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("149.55"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Madrid"))),
            "expiresAt", AttributeValue.fromN(Long.toString(expiry.getEpochSecond())),
            "ttl", AttributeValue.fromN(Long.toString(expiry.getEpochSecond()))));

        QueryOperation<Object, DynamoDbGetItemConfiguration, Object> getItem = getItemOperation();
        assertFalse(getItem instanceof BlockingOperation);

        DynamoDbGetItemConfiguration cfg = new DynamoDbGetItemConfiguration(
            Optional.of(tableName),
            Map.of("pk", "input.pk", "sk", "input.sk"),
            Optional.of(Map.of("city", "address.city")),
            Optional.of(true));

        QueryOutcome<Object> foundOutcome = getItem.query(new QueryInvocation<>(
            new KeyLookup("order_snapshots#ord-1", "order_snapshots#ord-1"),
            cfg,
            cast(OrderView.class),
            ConnectorExecutionContext.empty())).toCompletableFuture().get(15, TimeUnit.SECONDS);

        assertEquals(
            new OrderView("ord-1", "APPROVED", new BigDecimal("149.55"), "Madrid",
                Optional.empty(), Optional.of(expiry)),
            assertInstanceOf(QueryOutcome.Found.class, foundOutcome).output());

        QueryOutcome<Object> missingOutcome = getItem.query(new QueryInvocation<>(
            new KeyLookup("order_snapshots#missing", "order_snapshots#missing"),
            cfg,
            cast(OrderView.class),
            ConnectorExecutionContext.empty())).toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertInstanceOf(QueryOutcome.NotFound.class, missingOutcome);
    }

    @Test
    void queryPartitionSupportsSortConditionsAdr0016FiltersGsiBackpressureCancellationAndOrderingGuard()
        throws Exception {
        // Partition items in sort-key order
        putItem(Map.of(
            "pk", AttributeValue.fromS("tenant#acme"),
            "sk", AttributeValue.fromS("ord#2026-01"),
            "gsiPk", AttributeValue.fromS("STATUS#APPROVED"),
            "gsiSk", AttributeValue.fromS("2026-01"),
            "id", AttributeValue.fromS("ord-1"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("10.00"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Madrid"))),
            "memo", AttributeValue.fromS("first"),
            "deletedAt", AttributeValue.fromNul(true)));
        putItem(Map.of(
            "pk", AttributeValue.fromS("tenant#acme"),
            "sk", AttributeValue.fromS("ord#2026-02"),
            "gsiPk", AttributeValue.fromS("STATUS#APPROVED"),
            "gsiSk", AttributeValue.fromS("2026-01"), // Intentional duplicate GSI sort key to test OrderingGuard
            "id", AttributeValue.fromS("ord-2"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("20.00"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Lisbon"))),
            "deletedAt", AttributeValue.fromNul(true)));
        putItem(Map.of(
            "pk", AttributeValue.fromS("tenant#acme"),
            "sk", AttributeValue.fromS("ord#2026-03"),
            "gsiPk", AttributeValue.fromS("STATUS#REJECTED"),
            "gsiSk", AttributeValue.fromS("2026-03"),
            "id", AttributeValue.fromS("ord-3"),
            "status", AttributeValue.fromS("REJECTED"),
            "amount", AttributeValue.fromN("30.00"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Paris")))));
        // Note: ord-3 omits deletedAt (absent != NUL per ADR-0016)

        StreamingQueryOperation<Object, DynamoDbQueryPartitionConfiguration, Object> queryPartition =
            queryPartitionOperation();
        assertFalse(queryPartition instanceof BlockingOperation);

        // 1. ADR-0016 filter: deletedAt isNull=true matches ord-1 and ord-2 (explicit NUL), NOT ord-3 (absent)
        DynamoDbQueryPartitionConfiguration nullFilterCfg = new DynamoDbQueryPartitionConfiguration(
            Optional.of(tableName),
            Optional.empty(),
            Map.of("pk", "input.pk"),
            Optional.of(Map.of("sk", new DynamoDbPredicate("beginsWith", List.of("input.skPrefix")))),
            Optional.of(Map.of("deletedAt", new DynamoDbPredicate("isNull", List.of(true)))),
            Optional.of(Map.of("city", "address.city")),
            Optional.of(true),
            Optional.of(true),
            List.of("pk", "sk"),
            Optional.empty());

        QueryStream<Object> filteredStream = queryPartition.query(new QueryInvocation<>(
            new PartitionLookup("tenant#acme", "ord#2026-"),
            nullFilterCfg,
            cast(OrderView.class),
            ConnectorExecutionContext.empty()));
        List<Object> nullFiltered = Multi.createFrom().publisher(filteredStream.rows())
            .collect().asList().await().atMost(TIMEOUT);
        filteredStream.termination().toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals(2, nullFiltered.size());
        assertEquals("ord-1", ((OrderView) nullFiltered.get(0)).id());
        assertEquals("ord-2", ((OrderView) nullFiltered.get(1)).id());

        // 2. Backpressure + early cancellation after 1 item with scanIndexForward=false (descending)
        DynamoDbQueryPartitionConfiguration descCfg = new DynamoDbQueryPartitionConfiguration(
            Optional.of(tableName),
            Optional.empty(),
            Map.of("pk", "tenant#acme"),
            Optional.of(Map.of("sk", new DynamoDbPredicate("between", List.of("ord#2026-01", "ord#2026-03")))),
            Optional.empty(),
            Optional.of(Map.of("city", "address.city")),
            Optional.of(false),
            Optional.of(true),
            List.of("pk", "sk"),
            Optional.empty());

        QueryStream<Object> cancelStream = queryPartition.query(new QueryInvocation<>(
            new PartitionLookup("tenant#acme", "ord#"),
            descCfg,
            cast(OrderView.class),
            ConnectorExecutionContext.empty()));

        List<Object> received = new ArrayList<>();
        CompletableFuture<Void> cancelled = new CompletableFuture<>();
        cancelStream.rows().subscribe(new Flow.Subscriber<>() {
            private Flow.Subscription sub;

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                this.sub = subscription;
                subscription.request(1);
            }

            @Override
            public void onNext(Object item) {
                received.add(item);
                sub.cancel();
                cancelled.complete(null);
            }

            @Override
            public void onError(Throwable throwable) {
                cancelled.completeExceptionally(throwable);
            }

            @Override
            public void onComplete() {
                cancelled.complete(null);
            }
        });
        cancelled.get(15, TimeUnit.SECONDS);
        cancelStream.termination().toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals(1, received.size());
        assertEquals("ord-3", ((OrderView) received.getFirst()).id());

        // 3. GSI query with non-unique uniqueBy=[gsiPk, gsiSk] fails closed via OrderingGuard
        DynamoDbQueryPartitionConfiguration dupGsiCfg = new DynamoDbQueryPartitionConfiguration(
            Optional.of(tableName),
            Optional.of("gsi-status"),
            Map.of("gsiPk", "STATUS#APPROVED"),
            Optional.empty(),
            Optional.empty(),
            Optional.of(Map.of("city", "address.city")),
            Optional.of(true),
            Optional.of(false),
            List.of("gsiPk", "gsiSk"),
            Optional.empty());

        QueryStream<Object> failingStream = queryPartition.query(new QueryInvocation<>(
            new PartitionLookup("", ""),
            dupGsiCfg,
            cast(OrderView.class),
            ConnectorExecutionContext.empty()));
        assertThrows(
            IllegalStateException.class,
            () -> Multi.createFrom().publisher(failingStream.rows()).collect().asList().await().atMost(TIMEOUT));
        ExecutionException termError = assertThrows(
            ExecutionException.class,
            () -> failingStream.termination().toCompletableFuture().get(15, TimeUnit.SECONDS));
        assertInstanceOf(IllegalStateException.class, termError.getCause());
    }

    @Test
    void queryStepSupportCapturesAndReplaysUnaryAndStreamingQueriesDeterministically() throws Exception {
        putItem(Map.of(
            "pk", AttributeValue.fromS("cap#1"),
            "sk", AttributeValue.fromS("item#1"),
            "id", AttributeValue.fromS("c-1"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("11.00"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Madrid")))));
        putItem(Map.of(
            "pk", AttributeValue.fromS("cap#1"),
            "sk", AttributeValue.fromS("item#2"),
            "id", AttributeValue.fromS("c-2"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("22.00"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Bilbao")))));

        ConnectorBindingName bindingName = ConnectorBindingName.of("dynamo-store");
        ConnectorBindingRegistry registry = ConnectorBindingRegistry.fromProviders(
            List.of(new ConnectorBindingDefinition(
                bindingName, DynamoDbQueryConnector.PROVIDER_ID, 1, ConnectorConfigurationDocument.empty())),
            List.of(connector),
            prototype -> ConnectorProviderLease.of(connector, () -> { }));
        registry.activate(bindingName, ConnectorRuntimeContext.empty())
            .toCompletableFuture().get(15, TimeUnit.SECONDS);

        InMemoryQueryCaptureStore captureStore = new InMemoryQueryCaptureStore();
        QueryStepSupport support = new QueryStepSupport(List.of(), List.of(captureStore), registry);

        // 1. Unary get.item capture and deterministic replay after deletion
        Map<String, Object> getItemCfg = new LinkedHashMap<>();
        getItemCfg.put("table", tableName);
        getItemCfg.put("key", Map.of("pk", "input.pk", "sk", "input.sk"));
        getItemCfg.put("projection", Map.of("city", "address.city"));
        getItemCfg.put("consistentRead", true);

        QueryStepDescriptor unaryDescriptor = QueryStepDescriptor.nativeQuery(
            "LoadDynamoOrder",
            KeyLookup.class.getName(),
            OrderView.class.getName(),
            "ONE_TO_ONE",
            new NativeQuerySelector(
                bindingName,
                new ConnectorOperationIdentity(
                    DynamoDbQueryConnector.PROVIDER_ID, "get.item", ConnectorOperationKind.QUERY, 1),
                1),
            getItemCfg,
            QueryCapabilities.cacheable(),
            Optional.empty());

        PipelineExecutionContext unaryExec = new PipelineExecutionContext("tenant-1", "dynamo-unary-capture", 1);
        PipelineExecutionContextHolder.set(unaryExec);
        OrderView liveOne = support
            .queryOneToOne(Uni.createFrom().item(unaryDescriptor), new KeyLookup("cap#1", "item#1"), OrderView.class)
            .await().atMost(TIMEOUT);
        assertEquals("c-1", liveOne.id());

        // Delete live item to prove replay reads exclusively from QueryCaptureStore
        dynamoClient.deleteItem(DeleteItemRequest.builder()
            .tableName(tableName)
            .key(Map.of("pk", AttributeValue.fromS("cap#1"), "sk", AttributeValue.fromS("item#1")))
            .build()).join();

        OrderView replayedOne = support
            .queryOneToOne(Uni.createFrom().item(unaryDescriptor), new KeyLookup("cap#1", "item#1"), OrderView.class)
            .await().atMost(TIMEOUT);
        assertEquals(liveOne, replayedOne);

        // 2. Streaming query.partition capture and deterministic replay
        putItem(Map.of(
            "pk", AttributeValue.fromS("cap#1"),
            "sk", AttributeValue.fromS("item#1"),
            "id", AttributeValue.fromS("c-1"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("11.25"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Madrid")))));

        Map<String, Object> queryPartCfg = new LinkedHashMap<>();
        queryPartCfg.put("table", tableName);
        queryPartCfg.put("partition", Map.of("pk", "input.pk"));
        queryPartCfg.put("sortCondition", Map.of("sk", Map.of("operator", "beginsWith", "values", List.of("input.skPrefix"))));
        queryPartCfg.put("projection", Map.of("city", "address.city"));
        queryPartCfg.put("uniqueBy", List.of("pk", "sk"));
        queryPartCfg.put("consistentRead", true);

        QueryStepDescriptor streamDescriptor = QueryStepDescriptor.nativeStreamingQuery(
            "StreamDynamoOrders",
            PartitionLookup.class.getName(),
            OrderView.class.getName(),
            new NativeQuerySelector(
                bindingName,
                new ConnectorOperationIdentity(
                    DynamoDbQueryConnector.PROVIDER_ID, "query.partition", ConnectorOperationKind.QUERY, 1),
                1),
            queryPartCfg,
            List.of("pk", "skPrefix"));

        PipelineExecutionContext streamExec = new PipelineExecutionContext("tenant-1", "dynamo-stream-capture", 2);
        PipelineExecutionContextHolder.set(streamExec);
        List<OrderView> liveMany = support
            .queryOneToMany(
                Uni.createFrom().item(streamDescriptor),
                new PartitionLookup("cap#1", "item#"),
                OrderView.class)
            .collect().asList().await().atMost(TIMEOUT);
        assertEquals(List.of("c-1", "c-2"), liveMany.stream().map(OrderView::id).toList());

        // Delete both items and verify replay returns exact captured sequence
        for (String sk : List.of("item#1", "item#2")) {
            dynamoClient.deleteItem(DeleteItemRequest.builder()
                .tableName(tableName)
                .key(Map.of("pk", AttributeValue.fromS("cap#1"), "sk", AttributeValue.fromS(sk)))
                .build()).join();
        }
        List<OrderView> replayedMany = support
            .queryOneToMany(
                Uni.createFrom().item(streamDescriptor),
                new PartitionLookup("cap#1", "item#"),
                OrderView.class)
            .collect().asList().await().atMost(TIMEOUT);
        assertEquals(liveMany, replayedMany);

        // 3. Mid-stream abort does not seal a partial capture; retry re-queries DynamoDB fresh
        putItem(Map.of(
            "pk", AttributeValue.fromS("cap#abort"),
            "sk", AttributeValue.fromS("item#1"),
            "id", AttributeValue.fromS("a-1"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("5.25"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Vigo")))));
        putItem(Map.of(
            "pk", AttributeValue.fromS("cap#abort"),
            "sk", AttributeValue.fromS("item#2"),
            "id", AttributeValue.fromS("a-2"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("6.25"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Seville")))));

        PipelineExecutionContext abortExec = new PipelineExecutionContext("tenant-1", "dynamo-partial-abort", 3);
        PipelineExecutionContextHolder.set(abortExec);
        AtomicBoolean armed = new AtomicBoolean(true);
        Mapper<OrderView, OrderView> failOnceOnSecond = new Mapper<>() {
            @Override
            public OrderView fromExternal(OrderView external) {
                if ("a-2".equals(external.id()) && armed.compareAndSet(true, false)) {
                    throw new IllegalStateException("simulated downstream failure");
                }
                return external;
            }

            @Override
            public OrderView toExternal(OrderView domain) {
                return domain;
            }
        };
        assertThrows(IllegalStateException.class, () -> support.queryOneToMany(
            Uni.createFrom().item(streamDescriptor),
            new PartitionLookup("cap#abort", "item#"),
            OrderView.class,
            OrderView.class,
            failOnceOnSecond).collect().asList().await().atMost(TIMEOUT));
        assertFalse(armed.get());

        // Add third item before retry: proves partial prefix was NOT committed to capture store
        putItem(Map.of(
            "pk", AttributeValue.fromS("cap#abort"),
            "sk", AttributeValue.fromS("item#3"),
            "id", AttributeValue.fromS("a-3"),
            "status", AttributeValue.fromS("APPROVED"),
            "amount", AttributeValue.fromN("7.25"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Valencia")))));

        List<OrderView> retried = support.queryOneToMany(
            Uni.createFrom().item(streamDescriptor),
            new PartitionLookup("cap#abort", "item#"),
            OrderView.class,
            OrderView.class,
            failOnceOnSecond).collect().asList().await().atMost(TIMEOUT);
        assertEquals(List.of("a-1", "a-2", "a-3"), retried.stream().map(OrderView::id).toList());

        registry.stop(ConnectorRuntimeContext.empty()).toCompletableFuture().get(15, TimeUnit.SECONDS);
    }

    @Test
    void multiPageOver1MbWithFilterAndLimitPlusUtf8BinaryAndOptionalOnlyGetItem() throws Exception {
        // 1. Real >1 MB pagination: 12 items x ~150 KB (~1.8 MB total) with middle items excluded by filter
        String bigPad = "x".repeat(150_000);
        for (int i = 1; i <= 12; i++) {
            String sk = String.format("p#%02d", i);
            boolean keep = (i <= 2) || (i >= 10);
            putItem(Map.of(
                "pk", AttributeValue.fromS("big-partition"),
                "sk", AttributeValue.fromS(sk),
                "id", AttributeValue.fromS("big-" + i),
                "status", AttributeValue.fromS(keep ? "KEEP" : "SKIP"),
                "amount", AttributeValue.fromN(Integer.toString(i)),
                "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("Madrid"))),
                "padding", AttributeValue.fromS(bigPad)));
        }

        StreamingQueryOperation<Object, DynamoDbQueryPartitionConfiguration, Object> queryPartition =
            queryPartitionOperation();
        DynamoDbQueryPartitionConfiguration multiPageCfg = new DynamoDbQueryPartitionConfiguration(
            Optional.of(tableName),
            Optional.empty(),
            Map.of("pk", "big-partition"),
            Optional.empty(),
            Optional.of(Map.of("status", new DynamoDbPredicate("eq", List.of("KEEP")))),
            Optional.of(Map.of("city", "address.city")),
            Optional.of(true),
            Optional.of(true),
            List.of("pk", "sk"),
            Optional.of(4));

        QueryStream<Object> multiPageStream = queryPartition.query(new QueryInvocation<>(
            Map.of(), multiPageCfg, cast(OrderView.class), ConnectorExecutionContext.empty()));
        List<OrderView> multiPageRows = Multi.createFrom().publisher(multiPageStream.rows())
            .map(OrderView.class::cast)
            .collect().asList().await().atMost(TIMEOUT);
        multiPageStream.termination().toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals(List.of("big-1", "big-2", "big-10", "big-11"),
            multiPageRows.stream().map(OrderView::id).toList());

        // 2. Live UTF-8 byte-order between (U+E000 .. U+10000) and binary beginsWith filter
        byte[] binMatch = new byte[] { (byte) 0x80, 0x00, 0x01 };
        byte[] binOther = new byte[] { 0x7F, 0x00, 0x01 };
        putItem(Map.of(
            "pk", AttributeValue.fromS("utf8-bin"),
            "sk", AttributeValue.fromS("\uE000"),
            "id", AttributeValue.fromS("u-low"),
            "status", AttributeValue.fromS("OK"),
            "amount", AttributeValue.fromN("1"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("A"))),
            "token", AttributeValue.fromB(software.amazon.awssdk.core.SdkBytes.fromByteArray(binMatch))));
        putItem(Map.of(
            "pk", AttributeValue.fromS("utf8-bin"),
            "sk", AttributeValue.fromS("\uD800\uDC00"),
            "id", AttributeValue.fromS("u-high"),
            "status", AttributeValue.fromS("OK"),
            "amount", AttributeValue.fromN("2"),
            "address", AttributeValue.fromM(Map.of("city", AttributeValue.fromS("B"))),
            "token", AttributeValue.fromB(software.amazon.awssdk.core.SdkBytes.fromByteArray(binOther))));

        DynamoDbQueryPartitionConfiguration utf8BinCfg = new DynamoDbQueryPartitionConfiguration(
            Optional.of(tableName),
            Optional.empty(),
            Map.of("pk", "input.pk"),
            Optional.of(Map.of("sk", new DynamoDbPredicate("between", List.of("\uE000", "\uD800\uDC00")))),
            Optional.of(Map.of("token", new DynamoDbPredicate("beginsWith", List.of("input.binPrefix")))),
            Optional.of(Map.of("city", "address.city")),
            Optional.of(true),
            Optional.of(true),
            List.of("pk", "sk"),
            Optional.empty());

        QueryStream<Object> utf8BinStream = queryPartition.query(new QueryInvocation<>(
            new BinaryPrefixLookup("utf8-bin", new byte[] { (byte) 0x80, 0x00 }),
            utf8BinCfg,
            cast(OrderView.class),
            ConnectorExecutionContext.empty()));
        List<OrderView> utf8BinRows = Multi.createFrom().publisher(utf8BinStream.rows())
            .map(OrderView.class::cast)
            .collect().asList().await().atMost(TIMEOUT);
        utf8BinStream.termination().toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals(List.of("u-low"), utf8BinRows.stream().map(OrderView::id).toList());

        // 3. Live get.item on item whose only projected optional attribute is absent -> Found(Optional.empty())
        putItem(Map.of(
            "pk", AttributeValue.fromS("opt-only#1"),
            "sk", AttributeValue.fromS("opt-only#1")));
        DynamoDbGetItemConfiguration optOnlyCfg = new DynamoDbGetItemConfiguration(
            Optional.of(tableName),
            Map.of("pk", "opt-only#1", "sk", "opt-only#1"),
            Optional.of(Map.of("memo", "details.memo")),
            Optional.of(true));
        QueryOutcome<Object> optOutcome = getItemOperation().query(new QueryInvocation<>(
            Map.of(), optOnlyCfg, cast(OptionalOnlyView.class), ConnectorExecutionContext.empty()))
            .toCompletableFuture().get(15, TimeUnit.SECONDS);
        assertEquals(new OptionalOnlyView(Optional.empty()),
            assertInstanceOf(QueryOutcome.Found.class, optOutcome).output());
    }

    private void putItem(Map<String, AttributeValue> item) {
        dynamoClient.putItem(PutItemRequest.builder().tableName(tableName).item(item).build()).join();
    }

    @SuppressWarnings("unchecked")
    private static QueryOperation<Object, DynamoDbGetItemConfiguration, Object> getItemOperation() {
        return (QueryOperation<Object, DynamoDbGetItemConfiguration, Object>) connector.operations().stream()
            .filter(op -> "get.item".equals(op.id()))
            .findFirst()
            .orElseThrow();
    }

    @SuppressWarnings("unchecked")
    private static StreamingQueryOperation<Object, DynamoDbQueryPartitionConfiguration, Object>
        queryPartitionOperation() {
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
}
