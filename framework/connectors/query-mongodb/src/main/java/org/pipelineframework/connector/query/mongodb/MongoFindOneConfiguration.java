package org.pipelineframework.connector.query.mongodb;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Bindable unary Query configuration for {@code mongodb.query} {@code find.one}. */
public record MongoFindOneConfiguration(
    String collection,
    Optional<String> database,
    Map<String, MongoPredicate> where,
    Optional<Map<String, String>> projection,
    Optional<Map<String, String>> orderBy,
    Optional<Integer> limit,
    Optional<String> result
) {
    public MongoFindOneConfiguration {
        collection = Objects.requireNonNull(collection, "MongoDB collection must not be null");
        database = Objects.requireNonNull(database, "MongoDB database must not be null");
        where = immutable(where, "MongoDB predicates must not be null");
        projection = Objects.requireNonNull(projection, "MongoDB projection must not be null")
            .map(values -> immutable(values, "MongoDB projection values must not be null"));
        orderBy = Objects.requireNonNull(orderBy, "MongoDB ordering must not be null")
            .map(values -> immutable(values, "MongoDB ordering values must not be null"));
        limit = Objects.requireNonNull(limit, "MongoDB limit must not be null");
        result = Objects.requireNonNull(result, "MongoDB result mode must not be null");
    }

    private static <K, V> Map<K, V> immutable(Map<K, V> values, String message) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(Objects.requireNonNull(values, message)));
    }
}
