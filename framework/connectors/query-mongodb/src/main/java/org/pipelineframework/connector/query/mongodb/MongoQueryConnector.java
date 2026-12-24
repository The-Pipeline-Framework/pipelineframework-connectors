package org.pipelineframework.connector.query.mongodb;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoServerUnavailableException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import io.quarkus.mongodb.FindOptions;
import io.quarkus.mongodb.reactive.ReactiveMongoClient;
import io.quarkus.mongodb.reactive.ReactiveMongoCollection;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.logging.Logger;
import org.pipelineframework.connector.ConnectorConfigSchema;
import org.pipelineframework.connector.ConnectorOperation;
import org.pipelineframework.connector.ConnectorProvider;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderVersion;
import org.pipelineframework.connector.QueryCapabilities;
import org.pipelineframework.connector.QueryInvocation;
import org.pipelineframework.connector.QueryOperation;
import org.pipelineframework.connector.QueryOutcome;
import org.pipelineframework.connector.QueryStream;
import org.pipelineframework.connector.StreamingQueryOperation;

/**
 * First-party non-blocking MongoDB document Query connector backed by Quarkus
 * {@link ReactiveMongoClient} (ADR-0104).
 *
 * <p>Exposes two operations under provider {@code mongodb.query@1}:</p>
 * <ul>
 *   <li>{@code find.one} — unary captured query returning a single projected record</li>
 *   <li>{@code find.many} — finite cursor-backed streaming query with mandatory total ordering</li>
 * </ul>
 */
@ApplicationScoped
public final class MongoQueryConnector implements ConnectorProvider<Void> {
    private static final Logger LOG = Logger.getLogger(MongoQueryConnector.class);
    static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("mongodb.query");
    private static final int MONGO_UNAUTHORIZED_CODE = 13;
    private static final int MONGO_AUTH_FAILED_CODE = 18;

    private final Optional<Instance<ReactiveMongoClient>> mongoClientInstance;
    private final Optional<ReactiveMongoClient> directClient;
    private final Optional<String> defaultDatabase;
    private final MongoFindOneOperation findOneOperation = new MongoFindOneOperation();
    private final MongoFindManyOperation findManyOperation = new MongoFindManyOperation();

    /** Side-effect-free constructor used by connector artifact packaging. */
    public MongoQueryConnector() {
        this.mongoClientInstance = Optional.empty();
        this.directClient = Optional.empty();
        this.defaultDatabase = Optional.empty();
    }

    @Inject
    public MongoQueryConnector(Instance<ReactiveMongoClient> mongoClient) {
        this.mongoClientInstance = Optional.of(Objects.requireNonNull(mongoClient, "mongoClient must not be null"));
        this.directClient = Optional.empty();
        this.defaultDatabase = Optional.empty();
    }

    private MongoQueryConnector(ReactiveMongoClient directClient, Optional<String> defaultDatabase) {
        this.mongoClientInstance = Optional.empty();
        this.directClient = Optional.of(Objects.requireNonNull(directClient, "directClient must not be null"));
        this.defaultDatabase = Objects.requireNonNull(defaultDatabase, "defaultDatabase must not be null")
            .map(String::trim)
            .filter(v -> !v.isBlank());
    }

    /**
     * Creates a programmatic connector instance bound to an explicit {@link ReactiveMongoClient}
     * and optional default database name.
     */
    public static MongoQueryConnector forClient(ReactiveMongoClient client, Optional<String> defaultDatabase) {
        return new MongoQueryConnector(client, defaultDatabase);
    }

    @Override
    public ConnectorProviderId id() {
        return PROVIDER_ID;
    }

    @Override
    public ConnectorProviderVersion version() {
        return new ConnectorProviderVersion(1, 0);
    }

    @Override
    public Collection<? extends ConnectorOperation> operations() {
        return List.of(findOneOperation, findManyOperation);
    }

    private ReactiveMongoCollection<Document> resolveCollection(MongoQueryPlan plan) {
        ReactiveMongoClient client = resolveClient();
        String database = resolveDatabase(plan);
        return client.getDatabase(database).getCollection(plan.collection());
    }

    private ReactiveMongoClient resolveClient() {
        if (directClient.isPresent()) {
            return directClient.orElseThrow();
        }
        if (mongoClientInstance.isPresent() && mongoClientInstance.orElseThrow().isResolvable()) {
            return mongoClientInstance.orElseThrow().get();
        }
        throw new IllegalStateException(
            "No ReactiveMongoClient is available for connector mongodb.query");
    }

    private String resolveDatabase(MongoQueryPlan plan) {
        if (plan.database().isPresent()) {
            return plan.database().orElseThrow();
        }
        if (defaultDatabase.isPresent()) {
            return defaultDatabase.orElseThrow();
        }
        try {
            Optional<String> configured = ConfigProvider.getConfig()
                .getOptionalValue("quarkus.mongodb.database", String.class)
                .map(String::trim)
                .filter(v -> !v.isBlank());
            if (configured.isPresent()) {
                return configured.orElseThrow();
            }
        } catch (RuntimeException failure) {
            LOG.debugf(failure, "MicroProfile Config unavailable when resolving quarkus.mongodb.database");
        }
        throw new IllegalStateException(
            "No MongoDB database configured for connector mongodb.query; "
                + "declare config.database or set quarkus.mongodb.database");
    }

    private CompletionStage<Object> queryOne(
        MongoQueryPlan plan,
        Object input,
        Class<Object> outputType,
        Optional<Function<Object, ?>> localResultMapper
    ) {
        final ReactiveMongoCollection<Document> collection;
        final Bson filter;
        try {
            collection = resolveCollection(plan);
            filter = plan.buildFilter(input);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedStage(failure);
        }
        FindOptions options = new FindOptions().limit(plan.findOneMaxResults());
        plan.buildServerProjection(outputType).ifPresent(options::projection);
        plan.buildSort().ifPresent(options::sort);

        Uni<Object> query = collection.find(filter, options).collect().asList().map(documents -> {
            if (documents.isEmpty()) {
                throw new NotFoundException();
            }
            if (!plan.firstResultOnly() && documents.size() > 1) {
                throw new MultipleResultsException();
            }
            Object external = MongoDocumentProjector.project(documents.getFirst(), outputType, plan.projection());
            Object result = localResultMapper.isPresent()
                ? localResultMapper.orElseThrow().apply(external)
                : external;
            if (result == null) {
                throw new IllegalStateException("MongoDB query local result mapper returned null");
            }
            return result;
        });
        return query.subscribeAsCompletionStage();
    }

    private final class MongoFindOneOperation
        implements QueryOperation<Object, MongoFindOneConfiguration, Object> {
        private static final ConnectorConfigSchema<MongoFindOneConfiguration> CONFIGURATION_SCHEMA =
            ConnectorConfigSchema.record(MongoFindOneConfiguration.class, "mongodb.query.find.one", 1);

        @Override
        public String id() {
            return "find.one";
        }

        @Override
        public QueryCapabilities capabilities() {
            return QueryCapabilities.cacheable();
        }

        @Override
        public Optional<ConnectorConfigSchema<MongoFindOneConfiguration>> configurationSchema() {
            return Optional.of(CONFIGURATION_SCHEMA);
        }

        @Override
        @SuppressWarnings("unchecked")
        public CompletionStage<QueryOutcome<Object>> query(
            QueryInvocation<Object, MongoFindOneConfiguration, Object> invocation
        ) {
            MongoQueryPlan plan;
            try {
                plan = MongoQueryPlan.fromOne(id(), invocation.configuration());
            } catch (RuntimeException failure) {
                return CompletableFuture.failedStage(failure);
            }
            return queryOne(
                plan,
                invocation.input(),
                (Class<Object>) invocation.outputType(),
                (Optional<Function<Object, ?>>) (Optional<?>) invocation.localResultMapper())
                .handle((output, failure) -> classifyOutcome(id(), output, failure));
        }
    }

    private final class MongoFindManyOperation
        implements StreamingQueryOperation<Object, MongoFindManyConfiguration, Object> {
        private static final ConnectorConfigSchema<MongoFindManyConfiguration> CONFIGURATION_SCHEMA =
            ConnectorConfigSchema.record(MongoFindManyConfiguration.class, "mongodb.query.find.many", 1);

        @Override
        public String id() {
            return "find.many";
        }

        @Override
        public Optional<ConnectorConfigSchema<MongoFindManyConfiguration>> configurationSchema() {
            return Optional.of(CONFIGURATION_SCHEMA);
        }

        @Override
        @SuppressWarnings("unchecked")
        public QueryStream<Object> query(QueryInvocation<Object, MongoFindManyConfiguration, Object> invocation) {
            MongoQueryPlan plan = MongoQueryPlan.fromMany(id(), invocation.configuration());
            ReactiveMongoCollection<Document> collection = resolveCollection(plan);
            Bson filter = plan.buildFilter(invocation.input());
            FindOptions options = new FindOptions();
            Class<Object> outputType = (Class<Object>) invocation.outputType();
            Optional<Function<Object, ?>> localMapper =
                (Optional<Function<Object, ?>>) (Optional<?>) invocation.localResultMapper();
            plan.buildServerProjection(outputType).ifPresent(options::projection);
            plan.buildSort().ifPresent(options::sort);
            plan.streamingLimit().ifPresent(options::limit);

            Multi<Document> cursor = collection.find(filter, options);
            MongoCursorPublisher<Object> publisher = new MongoCursorPublisher<>(
                cursor,
                plan.orderingGuard(),
                document -> {
                    Object external = MongoDocumentProjector.project(document, outputType, plan.projection());
                    Object result = localMapper.isPresent()
                        ? localMapper.orElseThrow().apply(external)
                        : external;
                    if (result == null) {
                        throw new IllegalStateException("MongoDB streaming query local result mapper returned null");
                    }
                    return result;
                },
                plan.streamingLimit());
            return new QueryStream<>(publisher, publisher.termination());
        }
    }

    static QueryOutcome<Object> classifyOutcome(String queryId, Object output, Throwable failure) {
        if (failure == null) {
            return new QueryOutcome.Found<>(output);
        }
        Throwable cause = unwrap(failure);
        if (cause instanceof NotFoundException) {
            return new QueryOutcome.NotFound<>("not-found");
        }
        if (cause instanceof MultipleResultsException) {
            return new QueryOutcome.TerminalFailure<>("multiple-results");
        }
        if (isAuthenticationFailure(cause)) {
            LOG.warnf(cause, "MongoDB query %s failed authentication/authorization", queryId);
            return new QueryOutcome.AuthenticationRequired<>("mongodb-authentication-required");
        }
        if (isTransientFailure(cause)) {
            LOG.warnf(cause, "MongoDB query %s encountered transient availability failure", queryId);
            return new QueryOutcome.TemporarilyUnavailable<>("mongodb-temporarily-unavailable");
        }
        LOG.errorf(cause, "MongoDB query %s failed unexpectedly", queryId);
        return new QueryOutcome.TerminalFailure<>("mongodb-query-failed");
    }

    private static boolean isAuthenticationFailure(Throwable cause) {
        for (Throwable current = cause; current != null; current = current.getCause()) {
            if (current instanceof MongoSecurityException) {
                return true;
            }
            if (current instanceof MongoCommandException cmd
                && (cmd.getErrorCode() == MONGO_UNAUTHORIZED_CODE || cmd.getErrorCode() == MONGO_AUTH_FAILED_CODE)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isTransientFailure(Throwable cause) {
        for (Throwable current = cause; current != null; current = current.getCause()) {
            if (current instanceof MongoTimeoutException
                || current instanceof MongoSocketException
                || current instanceof MongoNotPrimaryException
                || current instanceof MongoNodeIsRecoveringException
                || current instanceof MongoServerUnavailableException) {
                return true;
            }
            if (current instanceof MongoException mongoException
                && (mongoException.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)
                    || mongoException.hasErrorLabel("RetryableWriteError"))) {
                return true;
            }
        }
        return false;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static final class NotFoundException extends RuntimeException {
    }

    private static final class MultipleResultsException extends RuntimeException {
    }
}
