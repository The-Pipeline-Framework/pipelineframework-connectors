package org.pipelineframework.connector.query.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Currency;
import java.util.Date;
import java.util.LinkedHashMap;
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
import java.util.concurrent.atomic.AtomicReference;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import io.smallrye.mutiny.Multi;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.QueryOutcome;

class MongoQueryPlanAndProjectorTest {

    @Test
    void rejectsOperatorInjectionInPathsAndCollections() {
        assertThrows(IllegalArgumentException.class, () -> MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "$admin",
                Optional.empty(),
                Map.of(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())));

        assertThrows(IllegalArgumentException.class, () -> MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "system.users",
                Optional.empty(),
                Map.of(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())));

        assertThrows(IllegalArgumentException.class, () -> MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.empty(),
                Map.of("$where", new MongoPredicate("eq", List.of("1==1"))),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())));

        assertThrows(IllegalArgumentException.class, () -> MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.empty(),
                Map.of("customer.$gt", new MongoPredicate("eq", List.of("a"))),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())));
    }

    @Test
    void enforcesTotalOrderSuffixForFindManyAndRejectsInvalidFindOneLimits() {
        assertThrows(IllegalArgumentException.class, () -> MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.empty(),
                Map.of(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(1),
                Optional.empty())));

        assertThrows(IllegalArgumentException.class, () -> MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.empty(),
                Map.of(),
                Optional.empty(),
                Optional.of(Map.of("_id", "asc")),
                Optional.of(2),
                Optional.empty())));

        Map<String, String> orderBy = new LinkedHashMap<>();
        orderBy.put("createdAt", "desc");
        orderBy.put("_id", "asc");

        // Valid suffix
        MongoQueryPlan valid = MongoQueryPlan.fromMany(
            "find.many",
            new MongoFindManyConfiguration(
                "orders",
                Optional.empty(),
                Map.of(),
                Optional.of(Map.of("orderId", "_id")),
                orderBy,
                List.of("_id"),
                Optional.of(50)));
        assertEquals(Optional.of(50), valid.streamingLimit());
        assertTrue(valid.buildServerProjection().isPresent());

        // Non-suffix uniqueBy rejected
        assertThrows(IllegalArgumentException.class, () -> MongoQueryPlan.fromMany(
            "find.many",
            new MongoFindManyConfiguration(
                "orders",
                Optional.empty(),
                Map.of(),
                Optional.empty(),
                orderBy,
                List.of("createdAt"),
                Optional.empty())));
    }

    @Test
    void validatesPredicateShapesAndAdr0016ExistsVersusIsNullFilters() {
        assertThrows(IllegalArgumentException.class, () -> new MongoPredicate("regex", List.of(".*")));
        assertThrows(IllegalArgumentException.class, () -> new MongoPredicate("between", List.of("only-one")));
        assertThrows(IllegalArgumentException.class, () -> new MongoPredicate("in", List.of()));
        assertThrows(IllegalArgumentException.class, () -> new MongoPredicate("exists", List.of("not-a-bool")));

        MongoQueryPlan plan = MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "customers",
                Optional.empty(),
                Map.of(
                    "email", new MongoPredicate("exists", List.of(true)),
                    "deletedAt", new MongoPredicate("isNull", List.of(true)),
                    "name", new MongoPredicate("prefix", List.of("input.prefix"))),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));

        BsonDocument rendered = plan.buildFilter(new PrefixInput("A.B(C)")).toBsonDocument();
        String json = rendered.toJson();
        assertTrue(json.contains("\"$exists\": true"), json);
        assertTrue(json.contains("\"$type\": 10"), json);
        assertTrue(json.contains("^A\\\\.B\\\\(C\\\\)"), json);
    }

    @Test
    void projectsNestedRecordsOptionalsDecimalsDatesAndAutomaticIdFallback() {
        UUID uuid = UUID.fromString("11111111-2222-3333-4444-555555555555");
        Instant createdAt = Instant.parse("2026-04-01T10:15:30Z");
        ObjectId rawOid = new ObjectId("507f1f77bcf86cd799439011");
        byte[] payload = new byte[] {1, 2, 3, 4};

        Document doc = new Document("_id", rawOid)
            .append("externalRef", uuid.toString())
            .append("amount", new Decimal128(new BigDecimal("199.95")))
            .append("createdAt", Date.from(createdAt))
            .append("billingDate", "2026-04-01")
            .append("localTime", "2026-04-01T10:15:30")
            .append("offsetTime", "2026-04-01T12:15:30+02:00")
            .append("currency", "EUR")
            .append("filePath", "/tmp/report.csv")
            .append("status", "ACTIVE")
            .append("rawBytes", new Binary(payload))
            .append("address", new Document("city", "Amsterdam").append("postalCode", "1011AB"))
            .append("tags", List.of("vip", "eu"))
            .append("scores", Set.of(10, 20))
            .append("metadata", new Document("region", "nl"))
            .append("optionalNote", "priority");

        RichProjection projected = MongoDocumentProjector.project(doc, RichProjection.class, Map.of());
        assertEquals(rawOid.toHexString(), projected.id());
        assertEquals(uuid, projected.externalRef());
        assertEquals(new BigDecimal("199.95"), projected.amount());
        assertEquals(createdAt, projected.createdAt());
        assertEquals(LocalDate.of(2026, 4, 1), projected.billingDate());
        assertEquals(LocalDateTime.of(2026, 4, 1, 10, 15, 30), projected.localTime());
        assertEquals(OffsetDateTime.of(2026, 4, 1, 12, 15, 30, 0, ZoneOffset.ofHours(2)), projected.offsetTime());
        assertEquals(Currency.getInstance("EUR"), projected.currency());
        assertEquals(Path.of("/tmp/report.csv"), projected.filePath());
        assertEquals(Status.ACTIVE, projected.status());
        assertArrayEquals(payload, projected.rawBytes());
        assertEquals(new Address("Amsterdam", "1011AB"), projected.address());
        assertEquals(List.of("vip", "eu"), projected.tags());
        assertEquals(Set.of(10, 20), projected.scores());
        assertEquals(Map.of("region", "nl"), projected.metadata());
        assertEquals(Optional.of("priority"), projected.optionalNote());
        assertEquals(Optional.empty(), projected.absentOptional());

        // Dotted explicit projection
        CitySummary summary = MongoDocumentProjector.project(
            doc,
            CitySummary.class,
            Map.of("id", "_id", "city", "address.city"));
        assertEquals(new CitySummary(rawOid.toHexString(), "Amsterdam"), summary);
    }

    @Test
    void orderingGuardRejectsDuplicateCompleteOrderingTuples() {
        Map<String, String> orderBy = new LinkedHashMap<>();
        orderBy.put("score", "asc");
        orderBy.put("_id", "asc");
        MongoQueryPlan plan = MongoQueryPlan.fromMany(
            "find.many",
            new MongoFindManyConfiguration(
                "scores", Optional.empty(), Map.of(), Optional.empty(), orderBy, List.of("_id"), Optional.empty()));
        MongoQueryPlan.OrderingGuard guard = plan.orderingGuard();

        guard.validateNext(new Document("score", 10).append("_id", "a"));
        guard.validateNext(new Document("score", 10).append("_id", "b"));
        assertThrows(IllegalStateException.class, () ->
            guard.validateNext(new Document("score", 10).append("_id", "b")));
    }

    @Test
    void cursorPublisherEnforcesSingleSubscriptionLimitAndCancellationTermination() throws Exception {
        AtomicBoolean cancelled = new AtomicBoolean();
        Multi<Document> source = Multi.createFrom().items(
                new Document("_id", "1").append("label", "first"),
                new Document("_id", "2").append("label", "second"),
                new Document("_id", "3").append("label", "third"))
            .onCancellation().invoke(() -> cancelled.set(true));

        MongoQueryPlan plan = MongoQueryPlan.fromMany(
            "find.many",
            new MongoFindManyConfiguration(
                "items", Optional.empty(), Map.of(), Optional.empty(),
                Map.of("_id", "asc"), List.of("_id"), Optional.of(2)));

        MongoCursorPublisher<SimpleItem> publisher = new MongoCursorPublisher<>(
            source,
            plan.orderingGuard(),
            doc -> MongoDocumentProjector.project(doc, SimpleItem.class, Map.of()),
            Optional.of(2));

        List<SimpleItem> received = new ArrayList<>();
        CompletableFuture<Void> completed = new CompletableFuture<>();
        publisher.subscribe(new Flow.Subscriber<>() {
            private Flow.Subscription subscription;

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                this.subscription = subscription;
                subscription.request(1);
            }

            @Override
            public void onNext(SimpleItem item) {
                received.add(item);
                subscription.request(1);
            }

            @Override
            public void onError(Throwable throwable) {
                completed.completeExceptionally(throwable);
            }

            @Override
            public void onComplete() {
                completed.complete(null);
            }
        });

        completed.get(5, TimeUnit.SECONDS);
        publisher.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(List.of(new SimpleItem("1", "first"), new SimpleItem("2", "second")), received);
        assertTrue(cancelled.get());

        // Second subscription is rejected cleanly
        AtomicReference<Throwable> secondError = new AtomicReference<>();
        publisher.subscribe(new Flow.Subscriber<>() {
            @Override
            public void onSubscribe(Flow.Subscription s) {
            }

            @Override
            public void onNext(SimpleItem item) {
            }

            @Override
            public void onError(Throwable throwable) {
                secondError.set(throwable);
            }

            @Override
            public void onComplete() {
            }
        });
        assertInstanceOf(IllegalStateException.class, secondError.get());
    }

    @Test
    void classifiesMongoFailuresIntoTypedQueryOutcomes() {
        QueryOutcome<Object> timeout = MongoQueryConnector.classifyOutcome(
            "find.one", null, new CompletionException(new MongoTimeoutException("timed out")));
        assertEquals(
            "mongodb-temporarily-unavailable",
            assertInstanceOf(QueryOutcome.TemporarilyUnavailable.class, timeout).code());

        MongoCommandException unauthorized = new MongoCommandException(
            new BsonDocument("ok", new BsonInt32(0))
                .append("code", new BsonInt32(13))
                .append("errmsg", new BsonString("not authorized")),
            new ServerAddress("localhost", 27017));
        QueryOutcome<Object> auth = MongoQueryConnector.classifyOutcome("find.one", null, unauthorized);
        assertEquals(
            "mongodb-authentication-required",
            assertInstanceOf(QueryOutcome.AuthenticationRequired.class, auth).code());

        MongoSecurityException security = new MongoSecurityException(
            com.mongodb.MongoCredential.createCredential("user", "admin", "bad".toCharArray()),
            "auth failed");
        assertInstanceOf(
            QueryOutcome.AuthenticationRequired.class,
            MongoQueryConnector.classifyOutcome("find.one", null, security));

        QueryOutcome<Object> other = MongoQueryConnector.classifyOutcome(
            "find.one", null, new IllegalArgumentException("bad input"));
        assertEquals("mongodb-query-failed", assertInstanceOf(QueryOutcome.TerminalFailure.class, other).code());
        assertFalse(MongoQueryConnector.PROVIDER_ID.value().isBlank());
    }

    @Test
    void rejectsOperatorMapsNullInputsInvertedBetweenAndPathCollisions() {
        MongoQueryPlan mapEqPlan = MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.empty(),
                Map.of("status", new MongoPredicate("eq", List.of(Map.of("$ne", "")))),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> mapEqPlan.buildFilter(new PrefixInput("x")));

        MongoQueryPlan inputPlan = MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.empty(),
                Map.of("status", new MongoPredicate("eq", List.of("input.prefix"))),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> inputPlan.buildFilter(new PrefixInput(null)));

        MongoQueryPlan invertedBetween = MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.empty(),
                Map.of("score", new MongoPredicate("between", List.of(100, 10))),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> invertedBetween.buildFilter(new PrefixInput("x")));

        MongoQueryPlan emptyInputRef = MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.empty(),
                Map.of("status", new MongoPredicate("eq", List.of("input."))),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> emptyInputRef.buildFilter(new PrefixInput("x")));

        assertThrows(IllegalArgumentException.class, () -> MongoQueryPlan.fromOne(
            "find.one",
            new MongoFindOneConfiguration(
                "orders",
                Optional.of("bad.db/name"),
                Map.of(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty())));

        // Covered child orderBy path must be stripped from server-side projection to avoid MongoDB error 31249.
        Map<String, String> orderBy = new LinkedHashMap<>();
        orderBy.put("address.city", "asc");
        orderBy.put("_id", "asc");
        MongoQueryPlan projPlan = MongoQueryPlan.fromMany(
            "find.many",
            new MongoFindManyConfiguration(
                "orders",
                Optional.empty(),
                Map.of(),
                Optional.of(Map.of("address", "address")),
                orderBy,
                List.of("_id"),
                Optional.empty()));
        String projJson = projPlan.buildServerProjection().orElseThrow().toBsonDocument().toJson();
        assertTrue(projJson.contains("\"address\": 1"), projJson);
        assertFalse(projJson.contains("\"address.city\""), projJson);

        // OrderingGuard: Decimal128 NaN, ObjectId vs String, and mixed numeric tie.
        MongoQueryPlan tiePlan = MongoQueryPlan.fromMany(
            "find.many",
            new MongoFindManyConfiguration(
                "scores", Optional.empty(), Map.of(), Optional.empty(),
                Map.of("v", "asc"), List.of("v"), Optional.empty()));
        MongoQueryPlan.OrderingGuard guard = tiePlan.orderingGuard();
        guard.validateNext(new Document("v", Decimal128.NaN));
        assertThrows(IllegalStateException.class, () -> guard.validateNext(new Document("v", Decimal128.NaN)));

        MongoQueryPlan.OrderingGuard oidGuard = tiePlan.orderingGuard();
        ObjectId oid = new ObjectId("507f1f77bcf86cd799439011");
        oidGuard.validateNext(new Document("v", oid));
        oidGuard.validateNext(new Document("v", oid.toHexString()));

        MongoQueryPlan.OrderingGuard numGuard = tiePlan.orderingGuard();
        numGuard.validateNext(new Document("v", 1));
        assertThrows(IllegalStateException.class, () -> numGuard.validateNext(new Document("v", 1.0)));
    }

    @Test
    void validatesWildcardMapKeyBounds() {
        Document doc = new Document("entries", new Document("k1", "v1"));
        assertThrows(
            IllegalArgumentException.class,
            () -> MongoDocumentProjector.project(doc, InvalidUpperWildcardMap.class, Map.of()));
        assertThrows(
            IllegalArgumentException.class,
            () -> MongoDocumentProjector.project(doc, InvalidLowerWildcardMap.class, Map.of()));
        ValidWildcardMap projected = MongoDocumentProjector.project(doc, ValidWildcardMap.class, Map.of());
        assertEquals(Map.of("k1", "v1"), projected.entries());
    }

    record InvalidUpperWildcardMap(Map<? extends Integer, String> entries) {
    }

    record InvalidLowerWildcardMap(Map<? super Integer, String> entries) {
    }

    record ValidWildcardMap(Map<? extends CharSequence, String> entries) {
    }

    enum Status {
        ACTIVE,
        ARCHIVED
    }

    record PrefixInput(String prefix) {
    }

    record Address(String city, String postalCode) {
    }

    record CitySummary(String id, String city) {
    }

    record SimpleItem(String id, String label) {
    }

    record RichProjection(
        String id,
        UUID externalRef,
        BigDecimal amount,
        Instant createdAt,
        LocalDate billingDate,
        LocalDateTime localTime,
        OffsetDateTime offsetTime,
        Currency currency,
        Path filePath,
        Status status,
        byte[] rawBytes,
        Address address,
        List<String> tags,
        Set<Integer> scores,
        Map<String, String> metadata,
        Optional<String> optionalNote,
        Optional<String> absentOptional
    ) {
    }
}
