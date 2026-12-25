package org.pipelineframework.connector.query.dynamodb;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Configuration contract for {@code dynamodb.query@1} {@code query.partition} streaming operations
 * (ADR-0105).
 *
 * <p>Always requires a single-entry {@code partition} map ({@code partitionKeyAttribute -> value}
 * or {@code "input.<path>"}) and optionally a single-entry {@code sortCondition} map
 * ({@code sortKeyAttribute -> DynamoDbPredicate}); implicit full-table {@code Scan} is
 * intentionally forbidden.</p>
 */
public record DynamoDbQueryPartitionConfiguration(
    Optional<String> table,
    Optional<String> indexName,
    Map<String, Object> partition,
    Optional<Map<String, DynamoDbPredicate>> sortCondition,
    Optional<Map<String, DynamoDbPredicate>> filter,
    Optional<Map<String, String>> projection,
    Optional<Boolean> scanIndexForward,
    Optional<Boolean> consistentRead,
    List<String> uniqueBy,
    Optional<Integer> limit
) {
    public DynamoDbQueryPartitionConfiguration {
        table = table == null ? Optional.empty() : table;
        indexName = indexName == null ? Optional.empty() : indexName;
        partition = partition == null ? Map.of() : partition;
        sortCondition = sortCondition == null ? Optional.empty() : sortCondition;
        filter = filter == null ? Optional.empty() : filter;
        projection = projection == null ? Optional.empty() : projection;
        scanIndexForward = scanIndexForward == null ? Optional.empty() : scanIndexForward;
        consistentRead = consistentRead == null ? Optional.empty() : consistentRead;
        uniqueBy = uniqueBy == null ? List.of() : List.copyOf(uniqueBy);
        limit = limit == null ? Optional.empty() : limit;
    }
}
