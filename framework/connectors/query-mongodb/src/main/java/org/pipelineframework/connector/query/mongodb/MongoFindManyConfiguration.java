package org.pipelineframework.connector.query.mongodb;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Bindable finite-streaming Query configuration for {@code mongodb.query} {@code find.many}. */
public record MongoFindManyConfiguration(
    String collection,
    Optional<String> database,
    Map<String, MongoPredicate> where,
    Optional<Map<String, String>> projection,
    Map<String, String> orderBy,
    List<String> uniqueBy,
    Optional<Integer> limit
) {
    public MongoFindManyConfiguration {
        collection = Objects.requireNonNull(collection, "MongoDB collection must not be null");
        database = Objects.requireNonNull(database, "MongoDB database must not be null");
        where = immutable(where, "MongoDB predicates must not be null");
        projection = Objects.requireNonNull(projection, "MongoDB projection must not be null")
            .map(values -> immutable(values, "MongoDB projection values must not be null"));
        orderBy = immutable(orderBy, "MongoDB ordering must not be null");
        uniqueBy = List.copyOf(Objects.requireNonNull(uniqueBy, "MongoDB unique ordering must not be null"));
        limit = Objects.requireNonNull(limit, "MongoDB limit must not be null");
    }

    private static <K, V> Map<K, V> immutable(Map<K, V> values, String message) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(Objects.requireNonNull(values, message)));
    }
}
