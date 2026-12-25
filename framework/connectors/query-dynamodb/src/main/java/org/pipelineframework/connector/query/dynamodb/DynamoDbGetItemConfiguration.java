package org.pipelineframework.connector.query.dynamodb;

import java.util.Map;
import java.util.Optional;

/**
 * Configuration contract for {@code dynamodb.query@1} {@code get.item} unary operations (ADR-0105).
 */
public record DynamoDbGetItemConfiguration(
    Optional<String> table,
    Map<String, Object> key,
    Optional<Map<String, String>> projection,
    Optional<Boolean> consistentRead
) {
    public DynamoDbGetItemConfiguration {
        table = table == null ? Optional.empty() : table;
        key = key == null ? Map.of() : key;
        projection = projection == null ? Optional.empty() : projection;
        consistentRead = consistentRead == null ? Optional.empty() : consistentRead;
    }
}
