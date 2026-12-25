package org.pipelineframework.connector.query.dynamodb;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;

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
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.InternalServerErrorException;
import software.amazon.awssdk.services.dynamodb.model.LimitExceededException;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.RequestLimitExceededException;

/**
 * First-party non-blocking AWS DynamoDB Query connector backed by AWS SDK v2
 * {@link DynamoDbAsyncClient} (ADR-0105).
 *
 * <p>Exposes two operations under provider {@code dynamodb.query@1}:</p>
 * <ul>
 *   <li>{@code get.item} — unary point lookup by exact key ({@code GetItem})</li>
 *   <li>{@code query.partition} — paginated streaming partition/index query ({@code Query}) with
 *       mandatory total-order uniqueness ({@code uniqueBy}); never issues implicit {@code Scan}</li>
 * </ul>
 */
@ApplicationScoped
public final class DynamoDbQueryConnector implements ConnectorProvider<Void> {
    private static final Logger LOG = Logger.getLogger(DynamoDbQueryConnector.class);
    static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("dynamodb.query");

    private static final int MAX_CAUSE_DEPTH = 16;

    private static final Set<String> AUTH_ERROR_CODES = Set.of(
        "AccessDenied",
        "AccessDeniedException",
        "UnrecognizedClientException",
        "InvalidSignatureException",
        "SignatureDoesNotMatch",
        "MissingAuthenticationTokenException",
        "InvalidClientTokenId",
        "ExpiredToken",
        "ExpiredTokenException",
        "IncompleteSignature"
    );

    private static final Set<String> TRANSIENT_ERROR_CODES = Set.of(
        "ThrottlingException",
        "ProvisionedThroughputExceededException",
        "RequestLimitExceeded",
        "RequestLimitExceededException",
        "LimitExceededException",
        "InternalServerError",
        "ServiceUnavailable"
    );

    private final Optional<Instance<DynamoDbAsyncClient>> dynamoClientInstance;
    private final Optional<DynamoDbAsyncClient> directClient;
    private final Optional<String> defaultTable;
    private final DynamoDbGetItemOperation getItemOperation = new DynamoDbGetItemOperation();
    private final DynamoDbQueryPartitionOperation queryPartitionOperation = new DynamoDbQueryPartitionOperation();

    /** Side-effect-free constructor used by connector artifact packaging. */
    public DynamoDbQueryConnector() {
        this.dynamoClientInstance = Optional.empty();
        this.directClient = Optional.empty();
        this.defaultTable = Optional.empty();
    }

    @Inject
    public DynamoDbQueryConnector(Instance<DynamoDbAsyncClient> dynamoClient) {
        this.dynamoClientInstance = Optional.of(Objects.requireNonNull(dynamoClient, "dynamoClient must not be null"));
        this.directClient = Optional.empty();
        this.defaultTable = Optional.empty();
    }

    private DynamoDbQueryConnector(DynamoDbAsyncClient directClient, Optional<String> defaultTable) {
        this.dynamoClientInstance = Optional.empty();
        this.directClient = Optional.of(Objects.requireNonNull(directClient, "directClient must not be null"));
        this.defaultTable = Objects.requireNonNull(defaultTable, "defaultTable must not be null")
            .map(String::trim)
            .filter(v -> !v.isBlank())
            .map(DynamoDbQueryPlan::validateTableName);
    }

    /**
     * Creates a programmatic connector instance bound to an explicit {@link DynamoDbAsyncClient}
     * and optional default table name.
     */
    public static DynamoDbQueryConnector forClient(DynamoDbAsyncClient client, Optional<String> defaultTable) {
        return new DynamoDbQueryConnector(client, defaultTable);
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
        return List.of(getItemOperation, queryPartitionOperation);
    }

    private DynamoDbAsyncClient resolveClient() {
        if (directClient.isPresent()) {
            return directClient.orElseThrow();
        }
        if (dynamoClientInstance.isPresent() && dynamoClientInstance.orElseThrow().isResolvable()) {
            return dynamoClientInstance.orElseThrow().get();
        }
        throw new IllegalStateException(
            "No DynamoDbAsyncClient is available for connector dynamodb.query");
    }

    private String resolveTable(DynamoDbQueryPlan plan) {
        if (plan.table().isPresent()) {
            return plan.table().orElseThrow();
        }
        if (defaultTable.isPresent()) {
            return defaultTable.orElseThrow();
        }
        try {
            var config = ConfigProvider.getConfig();
            Optional<String> configured = config
                .getOptionalValue("persistence.dynamodb.table", String.class)
                .map(String::trim)
                .filter(v -> !v.isBlank());
            if (configured.isPresent()) {
                String prefix = config
                    .getOptionalValue("persistence.dynamodb.table-prefix", String.class)
                    .map(String::trim)
                    .orElse("");
                return DynamoDbQueryPlan.validateTableName(prefix + configured.orElseThrow());
            }
        } catch (IllegalArgumentException invalidName) {
            throw invalidName;
        } catch (RuntimeException failure) {
            LOG.debugf(failure, "MicroProfile Config unavailable when resolving persistence.dynamodb.table");
        }
        throw new IllegalStateException(
            "No DynamoDB table configured for connector dynamodb.query; "
                + "declare config.table or set persistence.dynamodb.table");
    }

    private final class DynamoDbGetItemOperation
        implements QueryOperation<Object, DynamoDbGetItemConfiguration, Object> {
        private static final ConnectorConfigSchema<DynamoDbGetItemConfiguration> CONFIGURATION_SCHEMA =
            ConnectorConfigSchema.record(DynamoDbGetItemConfiguration.class, "dynamodb.query.get.item", 1);

        @Override
        public String id() {
            return "get.item";
        }

        @Override
        public QueryCapabilities capabilities() {
            return QueryCapabilities.cacheable();
        }

        @Override
        public Optional<ConnectorConfigSchema<DynamoDbGetItemConfiguration>> configurationSchema() {
            return Optional.of(CONFIGURATION_SCHEMA);
        }

        @Override
        @SuppressWarnings("unchecked")
        public CompletionStage<QueryOutcome<Object>> query(
            QueryInvocation<Object, DynamoDbGetItemConfiguration, Object> invocation
        ) {
            final DynamoDbQueryPlan plan;
            final DynamoDbAsyncClient client;
            final GetItemRequest request;
            final Class<Object> outputType = (Class<Object>) invocation.outputType();
            final Optional<Function<Object, ?>> localMapper =
                (Optional<Function<Object, ?>>) (Optional<?>) invocation.localResultMapper();
            try {
                plan = DynamoDbQueryPlan.fromGetItem(id(), invocation.configuration());
                client = resolveClient();
                String table = resolveTable(plan);
                request = plan.buildGetItemRequest(table, invocation.input(), outputType);
            } catch (RuntimeException failure) {
                return CompletableFuture.failedStage(failure);
            }

            return client.getItem(request).thenApply(response -> {
                if (!response.hasItem() || response.item().isEmpty()) {
                    throw new NotFoundException();
                }
                Object external = DynamoDbItemProjector.project(response.item(), outputType, plan.projection());
                Object result = localMapper.isPresent()
                    ? localMapper.orElseThrow().apply(external)
                    : external;
                if (result == null) {
                    throw new IllegalStateException("DynamoDB query local result mapper returned null");
                }
                return result;
            }).handle((output, failure) -> classifyOutcome(id(), output, failure));
        }
    }

    private final class DynamoDbQueryPartitionOperation
        implements StreamingQueryOperation<Object, DynamoDbQueryPartitionConfiguration, Object> {
        private static final ConnectorConfigSchema<DynamoDbQueryPartitionConfiguration> CONFIGURATION_SCHEMA =
            ConnectorConfigSchema.record(DynamoDbQueryPartitionConfiguration.class, "dynamodb.query.partition", 1);

        @Override
        public String id() {
            return "query.partition";
        }

        @Override
        public Optional<ConnectorConfigSchema<DynamoDbQueryPartitionConfiguration>> configurationSchema() {
            return Optional.of(CONFIGURATION_SCHEMA);
        }

        @Override
        @SuppressWarnings("unchecked")
        public QueryStream<Object> query(
            QueryInvocation<Object, DynamoDbQueryPartitionConfiguration, Object> invocation
        ) {
            DynamoDbQueryPlan plan = DynamoDbQueryPlan.fromQueryPartition(id(), invocation.configuration());
            DynamoDbAsyncClient client = resolveClient();
            String table = resolveTable(plan);
            Class<Object> outputType = (Class<Object>) invocation.outputType();
            Optional<Function<Object, ?>> localMapper =
                (Optional<Function<Object, ?>>) (Optional<?>) invocation.localResultMapper();
            QueryRequest request = plan.buildQueryRequest(table, invocation.input(), outputType);

            var itemPublisher = client.queryPaginator(request).items();
            DynamoDbPagePublisher<Object> publisher = new DynamoDbPagePublisher<>(
                itemPublisher,
                plan.orderingGuard(),
                item -> {
                    Object external = DynamoDbItemProjector.project(item, outputType, plan.projection());
                    Object result = localMapper.isPresent()
                        ? localMapper.orElseThrow().apply(external)
                        : external;
                    if (result == null) {
                        throw new IllegalStateException("DynamoDB streaming query local result mapper returned null");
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
        if (isAuthenticationFailure(cause)) {
            LOG.warnf(cause, "DynamoDB query %s failed authentication/authorization", queryId);
            return new QueryOutcome.AuthenticationRequired<>("dynamodb-authentication-required");
        }
        if (isTransientFailure(cause)) {
            LOG.warnf(cause, "DynamoDB query %s encountered transient availability failure", queryId);
            return new QueryOutcome.TemporarilyUnavailable<>("dynamodb-temporarily-unavailable");
        }
        LOG.errorf(cause, "DynamoDB query %s failed unexpectedly", queryId);
        return new QueryOutcome.TerminalFailure<>("dynamodb-query-failed");
    }

    private static boolean isAuthenticationFailure(Throwable cause) {
        int depth = 0;
        for (Throwable current = cause; current != null && depth++ < MAX_CAUSE_DEPTH; current = current.getCause()) {
            if (current instanceof AwsServiceException aws) {
                if (aws.statusCode() == 401 || aws.statusCode() == 403) {
                    return true;
                }
                AwsErrorDetails details = aws.awsErrorDetails();
                String code = details != null ? details.errorCode() : "";
                if (code != null && AUTH_ERROR_CODES.contains(code)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isTransientFailure(Throwable cause) {
        int depth = 0;
        for (Throwable current = cause; current != null && depth++ < MAX_CAUSE_DEPTH; current = current.getCause()) {
            if (current instanceof ProvisionedThroughputExceededException
                || current instanceof RequestLimitExceededException
                || current instanceof LimitExceededException
                || current instanceof InternalServerErrorException
                || current instanceof SdkClientException
                || current instanceof TimeoutException
                || current instanceof io.smallrye.mutiny.TimeoutException) {
                return true;
            }
            if (current instanceof AwsServiceException aws) {
                if (aws.isThrottlingException() || aws.statusCode() == 429 || aws.statusCode() >= 500) {
                    return true;
                }
                AwsErrorDetails details = aws.awsErrorDetails();
                String code = details != null ? details.errorCode() : "";
                if (code != null && TRANSIENT_ERROR_CODES.contains(code)) {
                    return true;
                }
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
}
