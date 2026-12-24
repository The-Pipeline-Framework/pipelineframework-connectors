package org.pipelineframework.connector.query.mongodb;

import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Currency;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Sorts;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

/**
 * Validated, injection-safe query plan for {@code mongodb.query} operations (ADR-0104).
 */
public final class MongoQueryPlan {
    private static final Pattern COLLECTION_PATTERN = Pattern.compile("[A-Za-z_][A-Za-z0-9_.-]*");
    private static final Pattern PATH_SEGMENT_PATTERN = Pattern.compile("[A-Za-z_][A-Za-z0-9_-]*");
    private static final String INPUT_PREFIX = "input.";
    private static final Set<String> ORDER_DIRECTIONS = Set.of("asc", "desc");
    private static final Pattern REGEX_META = Pattern.compile("([\\\\.^$|?*+()\\[\\]{}])");

    private final String queryId;
    private final String collection;
    private final Optional<String> database;
    private final Map<String, MongoPredicate> where;
    private final Map<String, String> projection;
    private final Map<String, String> orderBy;
    private final Optional<Integer> limit;

    private MongoQueryPlan(
        String queryId,
        String collection,
        Optional<String> database,
        Map<String, MongoPredicate> where,
        Map<String, String> projection,
        Map<String, String> orderBy,
        Optional<Integer> limit
    ) {
        this.queryId = queryId;
        this.collection = collection;
        this.database = database;
        this.where = Collections.unmodifiableMap(new LinkedHashMap<>(where));
        this.projection = Collections.unmodifiableMap(new LinkedHashMap<>(projection));
        this.orderBy = Collections.unmodifiableMap(new LinkedHashMap<>(orderBy));
        this.limit = limit;
    }

    public static MongoQueryPlan fromOne(String queryId, MongoFindOneConfiguration configuration) {
        Objects.requireNonNull(configuration, "configuration must not be null");
        String collection = validateCollection(configuration.collection());
        Map<String, MongoPredicate> where = configuration.where();
        Map<String, String> projection = configuration.projection().orElse(Map.of());
        Map<String, String> orderBy = configuration.orderBy().orElse(Map.of());
        Optional<Integer> limit = configuration.limit();
        String result = configuration.result().orElse("single");

        validateCommon(where, projection, orderBy);
        if (limit.isPresent() && limit.orElseThrow() != 1) {
            throw new IllegalArgumentException("query mongodb.limit supports only 1 for find.one");
        }
        if (limit.isPresent() && orderBy.isEmpty()) {
            throw new IllegalArgumentException("query mongodb.limit requires orderBy for find.one");
        }
        if (!"single".equals(result)) {
            throw new IllegalArgumentException("query mongodb.result supports only 'single'");
        }
        return new MongoQueryPlan(
            queryId, collection, normalizeDatabase(configuration.database()), where, projection, orderBy, limit);
    }

    public static MongoQueryPlan fromMany(String queryId, MongoFindManyConfiguration configuration) {
        Objects.requireNonNull(configuration, "configuration must not be null");
        String collection = validateCollection(configuration.collection());
        Map<String, MongoPredicate> where = configuration.where();
        Map<String, String> projection = configuration.projection().orElse(Map.of());
        Map<String, String> orderBy = configuration.orderBy();
        List<String> uniqueBy = configuration.uniqueBy();
        Optional<Integer> limit = configuration.limit();

        validateCommon(where, projection, orderBy);
        validateTotalOrder(orderBy, uniqueBy);
        if (limit.isPresent() && limit.orElseThrow() <= 0) {
            throw new IllegalArgumentException("query mongodb.limit must be positive");
        }
        return new MongoQueryPlan(
            queryId, collection, normalizeDatabase(configuration.database()), where, projection, orderBy, limit);
    }

    public String queryId() {
        return queryId;
    }

    public String collection() {
        return collection;
    }

    public Optional<String> database() {
        return database;
    }

    public Map<String, String> projection() {
        return projection;
    }

    public Optional<Integer> streamingLimit() {
        return limit;
    }

    public int findOneMaxResults() {
        return limit.filter(v -> v == 1).isPresent() ? 1 : 2;
    }

    public boolean firstResultOnly() {
        return limit.filter(v -> v == 1).isPresent();
    }

    public Bson buildFilter(Object input) {
        if (where.isEmpty()) {
            return Filters.empty();
        }
        List<Bson> clauses = new ArrayList<>(where.size());
        for (Map.Entry<String, MongoPredicate> entry : where.entrySet()) {
            clauses.add(toBsonFilter(entry.getKey(), entry.getValue(), input));
        }
        return clauses.size() == 1 ? clauses.getFirst() : Filters.and(clauses);
    }

    public Optional<Bson> buildSort() {
        if (orderBy.isEmpty()) {
            return Optional.empty();
        }
        List<Bson> sorts = new ArrayList<>(orderBy.size());
        for (Map.Entry<String, String> entry : orderBy.entrySet()) {
            String dir = entry.getValue().trim().toLowerCase(Locale.ROOT);
            sorts.add("desc".equals(dir) ? Sorts.descending(entry.getKey()) : Sorts.ascending(entry.getKey()));
        }
        return Optional.of(sorts.size() == 1 ? sorts.getFirst() : Sorts.orderBy(sorts));
    }

    /**
     * Builds a server-side BSON projection covering all projected output fields plus all
     * {@code orderBy} fields (needed by {@link OrderingGuard}). Returns empty when no explicit
     * projection is declared so full documents are returned for direct record component binding.
     */
    public Optional<Bson> buildServerProjection() {
        return buildServerProjection(Object.class);
    }

    /**
     * Builds a server-side BSON projection covering all projected output fields, any unmapped
     * fallback record component names (plus {@code _id} for {@code id}), and all {@code orderBy}
     * fields (needed by {@link OrderingGuard}). Returns empty when no explicit projection is
     * declared so full documents are returned for direct binding.
     */
    public Optional<Bson> buildServerProjection(Class<?> outputType) {
        if (projection.isEmpty()) {
            return Optional.empty();
        }
        Set<String> included = new LinkedHashSet<>(projection.values());
        if (outputType != null && outputType.isRecord()) {
            for (var component : outputType.getRecordComponents()) {
                String name = component.getName();
                if (!projection.containsKey(name)) {
                    included.add(name);
                    if ("id".equals(name)) {
                        included.add("_id");
                    }
                }
            }
        }
        included.addAll(orderBy.keySet());
        return Optional.of(Projections.include(removeCoveredChildPaths(included)));
    }

    private static List<String> removeCoveredChildPaths(Set<String> paths) {
        List<String> result = new ArrayList<>(paths.size());
        for (String candidate : paths) {
            boolean covered = false;
            for (String other : paths) {
                if (!other.equals(candidate) && candidate.startsWith(other + ".")) {
                    covered = true;
                    break;
                }
            }
            if (!covered) {
                result.add(candidate);
            }
        }
        return result;
    }

    public OrderingGuard orderingGuard() {
        return new OrderingGuard(List.copyOf(orderBy.keySet()));
    }

    private Bson toBsonFilter(String fieldPath, MongoPredicate predicate, Object input) {
        return switch (predicate.operator()) {
            case "eq" -> Filters.eq(fieldPath, resolveScalarValue(predicate.values().getFirst(), input));
            case "ne" -> Filters.ne(fieldPath, resolveScalarValue(predicate.values().getFirst(), input));
            case "gt" -> Filters.gt(fieldPath, resolveScalarValue(predicate.values().getFirst(), input));
            case "gte" -> Filters.gte(fieldPath, resolveScalarValue(predicate.values().getFirst(), input));
            case "lt" -> Filters.lt(fieldPath, resolveScalarValue(predicate.values().getFirst(), input));
            case "lte" -> Filters.lte(fieldPath, resolveScalarValue(predicate.values().getFirst(), input));
            case "between" -> {
                Object low = resolveScalarValue(predicate.values().get(0), input);
                Object high = resolveScalarValue(predicate.values().get(1), input);
                validateBetweenBounds(fieldPath, low, high);
                yield Filters.and(
                    Filters.gte(fieldPath, low),
                    Filters.lte(fieldPath, high));
            }
            case "in" -> Filters.in(fieldPath, resolveCollectionValues(predicate.values(), input, fieldPath, "in"));
            case "nin" -> Filters.nin(fieldPath, resolveCollectionValues(predicate.values(), input, fieldPath, "nin"));
            case "contains" -> Filters.eq(fieldPath, resolveScalarValue(predicate.values().getFirst(), input));
            case "prefix" -> {
                Object resolved = resolveScalarValue(predicate.values().getFirst(), input);
                if (!(resolved instanceof String text)) {
                    throw new IllegalArgumentException(
                        "MongoDB predicate 'prefix' on '" + fieldPath + "' requires a String value");
                }
                yield Filters.regex(fieldPath, "^" + escapeRegexLiteral(text));
            }
            case "exists" -> Filters.exists(fieldPath, (Boolean) predicate.values().getFirst());
            case "isNull" -> {
                // ADR-0016: keep field presence distinct from explicit BSON null.
                boolean wantNull = (Boolean) predicate.values().getFirst();
                if (wantNull) {
                    yield Filters.type(fieldPath, BsonType.NULL);
                }
                yield Filters.and(
                    Filters.exists(fieldPath, true),
                    Filters.not(Filters.type(fieldPath, BsonType.NULL)));
            }
            default -> throw new IllegalArgumentException("Unsupported MongoDB predicate: " + predicate.operator());
        };
    }

    private Object resolveScalarValue(Object raw, Object input) {
        Object value = bindRawValue(raw, input);
        Object bsonValue = toBsonQueryValue(value);
        if (bsonValue == null) {
            throw new IllegalArgumentException(
                "MongoDB predicate value must not resolve to null or Optional.empty(); use 'exists' or 'isNull' (ADR-0016)");
        }
        if (bsonValue instanceof Map<?, ?> || bsonValue instanceof org.bson.BsonDocument
            || bsonValue instanceof Collection<?> || bsonValue.getClass().isArray()) {
            throw new IllegalArgumentException(
                "MongoDB scalar predicate value must not be a document, map, or collection: "
                    + bsonValue.getClass().getName());
        }
        return bsonValue;
    }

    private List<Object> resolveCollectionValues(
        List<Object> rawValues,
        Object input,
        String fieldPath,
        String operator
    ) {
        if (rawValues.size() == 1 && isInputReference(rawValues.getFirst())) {
            Object bound = bindRawValue(rawValues.getFirst(), input);
            while (bound instanceof Optional<?> opt) {
                bound = opt.orElse(null);
            }
            if (bound == null) {
                throw new IllegalArgumentException(
                    "MongoDB predicate '" + operator + "' on '" + fieldPath + "' must not bind to null or Optional.empty()");
            }
            if (bound instanceof Collection<?> collection) {
                if (collection.isEmpty()) {
                    throw new IllegalArgumentException(
                        "MongoDB predicate '" + operator + "' on '" + fieldPath + "' must not bind to an empty collection");
                }
                List<Object> items = new ArrayList<>(collection.size());
                for (Object item : collection) {
                    items.add(requireCollectionElement(item, fieldPath, operator));
                }
                return items;
            }
            if (bound.getClass().isArray()) {
                int len = Array.getLength(bound);
                if (len == 0) {
                    throw new IllegalArgumentException(
                        "MongoDB predicate '" + operator + "' on '" + fieldPath + "' must not bind to an empty array");
                }
                List<Object> items = new ArrayList<>(len);
                for (int i = 0; i < len; i++) {
                    items.add(requireCollectionElement(Array.get(bound, i), fieldPath, operator));
                }
                return items;
            }
            return List.of(requireCollectionElement(bound, fieldPath, operator));
        }
        List<Object> items = new ArrayList<>(rawValues.size());
        for (Object raw : rawValues) {
            items.add(requireCollectionElement(bindRawValue(raw, input), fieldPath, operator));
        }
        return items;
    }

    private static Object requireCollectionElement(Object raw, String fieldPath, String operator) {
        Object bsonValue = toBsonQueryValue(raw);
        if (bsonValue == null) {
            throw new IllegalArgumentException(
                "MongoDB predicate '" + operator + "' on '" + fieldPath + "' must not contain null or Optional.empty() elements");
        }
        if (bsonValue instanceof Map<?, ?> || bsonValue instanceof org.bson.BsonDocument) {
            throw new IllegalArgumentException(
                "MongoDB predicate '" + operator + "' on '" + fieldPath + "' must not contain document/map values");
        }
        return bsonValue;
    }

    private Object bindRawValue(Object raw, Object input) {
        if (!isInputReference(raw)) {
            return raw;
        }
        String path = ((String) raw).substring(INPUT_PREFIX.length());
        validateDottedPath(path, "mongodb input reference");
        return readInputProperty(input, path).orElse(null);
    }

    private static boolean isInputReference(Object raw) {
        return raw instanceof String s && s.startsWith(INPUT_PREFIX);
    }

    private static Optional<Object> readInputProperty(Object root, String dottedPath) {
        if (root == null) {
            throw new IllegalArgumentException("MongoDB query input must not be null when binding 'input." + dottedPath + "'");
        }
        Object current = root;
        for (String segment : dottedPath.split("\\.", -1)) {
            if (current == null) {
                return Optional.empty();
            }
            if (current instanceof Optional<?> opt) {
                if (opt.isEmpty()) {
                    return Optional.empty();
                }
                current = opt.get();
            }
            current = readSingleProperty(current, segment);
        }
        return Optional.ofNullable(current);
    }

    private static void validateBetweenBounds(String fieldPath, Object low, Object high) {
        if (isBsonNumber(low) && isBsonNumber(high)) {
            BigDecimal lowBd = toComparableBigDecimal(low);
            BigDecimal highBd = toComparableBigDecimal(high);
            if (lowBd != null && highBd != null && lowBd.compareTo(highBd) > 0) {
                throw new IllegalArgumentException(
                    "MongoDB predicate 'between' on '" + fieldPath + "' has inverted bounds: " + low + " > " + high);
            }
            return;
        }
        if (low.getClass().equals(high.getClass()) && low instanceof Comparable<?>) {
            @SuppressWarnings("unchecked")
            int cmp = ((Comparable<Object>) low).compareTo(high);
            if (cmp > 0) {
                throw new IllegalArgumentException(
                    "MongoDB predicate 'between' on '" + fieldPath + "' has inverted bounds: " + low + " > " + high);
            }
        }
    }

    private static Object readSingleProperty(Object target, String name) {
        if (target instanceof Map<?, ?> map) {
            return map.get(name);
        }
        Class<?> type = target.getClass();
        String cap = Character.toUpperCase(name.charAt(0)) + name.substring(1);
        for (String candidate : List.of(name, "get" + cap, "is" + cap)) {
            try {
                Method method = type.getMethod(candidate);
                if (method.getParameterCount() == 0) {
                    return method.invoke(target);
                }
            } catch (NoSuchMethodException ignored) {
                // Try next accessor convention.
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException("Failed to read input property '" + name + "' on " + type.getName(), e);
            }
        }
        throw new IllegalArgumentException(
            "MongoDB query input type '" + type.getName() + "' has no readable property '" + name + "'");
    }

    static Object toBsonQueryValue(Object value) {
        return toBsonQueryOptional(value).orElse(null);
    }

    private static Optional<Object> toBsonQueryOptional(Object value) {
        if (value == null) {
            return Optional.empty();
        }
        if (value instanceof Optional<?> opt) {
            return opt.flatMap(MongoQueryPlan::toBsonQueryOptional);
        }
        if (value instanceof BigDecimal bd) {
            return Optional.of(new Decimal128(bd));
        }
        if (value instanceof Instant instant) {
            return Optional.of(Date.from(instant));
        }
        if (value instanceof LocalDate
            || value instanceof LocalDateTime
            || value instanceof OffsetDateTime
            || value instanceof UUID
            || value instanceof Path) {
            return Optional.of(value.toString());
        }
        if (value instanceof Currency currency) {
            return Optional.of(currency.getCurrencyCode());
        }
        if (value instanceof Enum<?> enumValue) {
            return Optional.of(enumValue.name());
        }
        if (value instanceof byte[] bytes) {
            return Optional.of(new Binary(bytes));
        }
        return Optional.of(value);
    }

    private static String escapeRegexLiteral(String text) {
        return REGEX_META.matcher(text).replaceAll("\\\\$1");
    }

    private static String validateCollection(String collection) {
        if (collection == null || collection.isBlank()) {
            throw new IllegalArgumentException("query mongodb.collection must not be blank");
        }
        String trimmed = collection.trim();
        if (!COLLECTION_PATTERN.matcher(trimmed).matches() || trimmed.startsWith("system.")) {
            throw new IllegalArgumentException(
                "Invalid MongoDB collection name '" + collection + "'");
        }
        return trimmed;
    }

    private static final Pattern INVALID_DB_CHARS = Pattern.compile("[/\\\\.\"$*<>:|?\\s\\x00]");

    private static Optional<String> normalizeDatabase(Optional<String> database) {
        return database.map(String::trim).filter(v -> !v.isBlank()).map(name -> {
            if (name.length() > 63 || INVALID_DB_CHARS.matcher(name).find()) {
                throw new IllegalArgumentException("Invalid MongoDB database name '" + name + "'");
            }
            return name;
        });
    }

    private static void validateCommon(
        Map<String, MongoPredicate> where,
        Map<String, String> projection,
        Map<String, String> orderBy
    ) {
        for (String path : where.keySet()) {
            validateDottedPath(path, "mongodb.where key");
        }
        for (Map.Entry<String, String> entry : projection.entrySet()) {
            validateSegment(entry.getKey(), "mongodb.projection key");
            validateDottedPath(entry.getValue(), "mongodb.projection value");
        }
        for (Map.Entry<String, String> entry : orderBy.entrySet()) {
            validateDottedPath(entry.getKey(), "mongodb.orderBy key");
            String dir = entry.getValue();
            if (dir == null || !ORDER_DIRECTIONS.contains(dir.trim().toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                    "Invalid MongoDB orderBy direction '" + dir + "' for '" + entry.getKey() + "': expected asc or desc");
            }
        }
    }

    private static void validateTotalOrder(Map<String, String> orderBy, List<String> uniqueBy) {
        if (orderBy.isEmpty()) {
            throw new IllegalArgumentException("streaming query mongodb.orderBy must not be empty");
        }
        if (uniqueBy.isEmpty()) {
            throw new IllegalArgumentException("streaming query mongodb.uniqueBy must not be empty");
        }
        uniqueBy.forEach(path -> validateDottedPath(path, "mongodb.uniqueBy value"));
        if (new HashSet<>(uniqueBy).size() != uniqueBy.size()) {
            throw new IllegalArgumentException("streaming query mongodb.uniqueBy must not contain duplicates");
        }
        List<String> orderedPaths = List.copyOf(orderBy.keySet());
        if (uniqueBy.size() > orderedPaths.size()
            || !orderedPaths.subList(orderedPaths.size() - uniqueBy.size(), orderedPaths.size()).equals(uniqueBy)) {
            throw new IllegalArgumentException("streaming query mongodb.uniqueBy must be an ordered suffix of orderBy");
        }
    }

    private static void validateDottedPath(String path, String label) {
        if (path == null || path.isBlank()) {
            throw new IllegalArgumentException(label + " must not be blank");
        }
        String[] segments = path.split("\\.", -1);
        for (String segment : segments) {
            validateSegment(segment, label);
        }
    }

    private static void validateSegment(String segment, String label) {
        if (segment == null || !PATH_SEGMENT_PATTERN.matcher(segment).matches()) {
            throw new IllegalArgumentException(
                "Invalid " + label + " segment '" + segment + "': expected [A-Za-z_][A-Za-z0-9_-]*");
        }
    }

    /**
     * Guards ONE_TO_MANY streaming retry lineage (ADR-0019) by rejecting adjacent documents whose
     * complete declared {@code orderBy} tuple is equal.
     */
    public static final class OrderingGuard {
        private final List<String> orderPaths;
        private List<Object> previousTuple;

        OrderingGuard(List<String> orderPaths) {
            this.orderPaths = List.copyOf(orderPaths);
        }

        public void validateNext(Document document) {
            Objects.requireNonNull(document, "document must not be null");
            List<Object> currentTuple = new ArrayList<>(orderPaths.size());
            for (String path : orderPaths) {
                currentTuple.add(readOrderingValue(document, path).orElse(null));
            }
            if (previousTuple != null && tuplesEqual(previousTuple, currentTuple)) {
                throw new IllegalStateException(
                    "MongoDB streaming query observed duplicate complete ordering tuple for orderBy "
                        + orderPaths + ": " + currentTuple
                        + ". Declared uniqueBy does not uniquely order the collection.");
            }
            previousTuple = currentTuple;
        }

        private static Optional<Object> readOrderingValue(Document document, String dottedPath) {
            Object current = document;
            for (String segment : dottedPath.split("\\.")) {
                if (current instanceof Collection<?> || (current != null && current.getClass().isArray())) {
                    throw new IllegalStateException(
                        "MongoDB streaming query orderBy path '" + dottedPath
                            + "' traverses an array; total ordering requires scalar fields (ADR-0019).");
                }
                if (!(current instanceof Map<?, ?> map) || !map.containsKey(segment)) {
                    return Optional.empty();
                }
                current = map.get(segment);
                if (current == null) {
                    return Optional.empty();
                }
            }
            if (current instanceof Collection<?> || current.getClass().isArray()) {
                throw new IllegalStateException(
                    "MongoDB streaming query orderBy path '" + dottedPath
                        + "' resolved to an array; MongoDB compares array fields by min/max element, "
                        + "so total ordering requires scalar fields (ADR-0019).");
            }
            return Optional.of(current);
        }

        private static boolean tuplesEqual(List<Object> a, List<Object> b) {
            if (a.size() != b.size()) {
                return false;
            }
            for (int i = 0; i < a.size(); i++) {
                if (!bsonValuesEqual(a.get(i), b.get(i))) {
                    return false;
                }
            }
            return true;
        }

        private static boolean bsonValuesEqual(Object left, Object right) {
            if (left == right) {
                return true;
            }
            if (left == null || right == null) {
                return false;
            }
            if (isBsonNumber(left) && isBsonNumber(right)) {
                if (left instanceof Decimal128 d1 && right instanceof Decimal128 d2) {
                    if (d1.isNaN() && d2.isNaN()) {
                        return true;
                    }
                    if (d1.isInfinite() || d2.isInfinite()) {
                        return d1.isInfinite() && d2.isInfinite() && d1.isNegative() == d2.isNegative();
                    }
                    if (d1.isNaN() || d2.isNaN()) {
                        return false;
                    }
                    return d1.bigDecimalValue().compareTo(d2.bigDecimalValue()) == 0;
                }
                if (left instanceof Double d1 && right instanceof Double d2) {
                    if (d1.isNaN() && d2.isNaN()) {
                        return true;
                    }
                    return Double.compare(d1, d2) == 0;
                }
                BigDecimal lbd = toComparableBigDecimal(left);
                BigDecimal rbd = toComparableBigDecimal(right);
                if (lbd != null && rbd != null) {
                    return lbd.compareTo(rbd) == 0;
                }
                return Objects.equals(left, right);
            }
            if (left instanceof Binary b1 && right instanceof Binary b2) {
                return b1.getType() == b2.getType() && Arrays.equals(b1.getData(), b2.getData());
            }
            if (left instanceof ObjectId o1 && right instanceof ObjectId o2) {
                return o1.equals(o2);
            }
            return Objects.equals(left, right);
        }
    }

    private static boolean isBsonNumber(Object value) {
        return value instanceof Number || value instanceof Decimal128;
    }

    private static BigDecimal toComparableBigDecimal(Object value) {
        if (value instanceof Decimal128 d) {
            if (d.isNaN() || d.isInfinite()) {
                return null;
            }
            return d.bigDecimalValue();
        }
        if (value instanceof BigDecimal bd) {
            return bd;
        }
        if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        if (value instanceof Double d) {
            if (d.isNaN() || d.isInfinite()) {
                return null;
            }
            return BigDecimal.valueOf(d);
        }
        if (value instanceof Float f) {
            if (f.isNaN() || f.isInfinite()) {
                return null;
            }
            return new BigDecimal(Float.toString(f));
        }
        return null;
    }
}
