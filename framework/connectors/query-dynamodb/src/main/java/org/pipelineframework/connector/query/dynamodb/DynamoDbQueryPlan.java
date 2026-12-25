package org.pipelineframework.connector.query.dynamodb;

import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;

/**
 * Validated, injection-safe query plan for {@code dynamodb.query@1} operations (ADR-0105).
 */
public final class DynamoDbQueryPlan {
    private static final Pattern TABLE_OR_INDEX_PATTERN = Pattern.compile("[A-Za-z0-9_.-]{3,255}");
    private static final Pattern PATH_SEGMENT_PATTERN = Pattern.compile("[A-Za-z_][A-Za-z0-9_-]*");
    private static final String INPUT_PREFIX = "input.";
    private static final int MAX_IN_VALUES = 100;

    private final String queryId;
    private final Optional<String> table;
    private final Optional<String> indexName;
    private final Map<String, Object> getItemKey;
    private final Optional<String> partitionKey;
    private final Optional<Object> partitionValue;
    private final Optional<String> sortKey;
    private final Optional<DynamoDbPredicate> sortCondition;
    private final Map<String, DynamoDbPredicate> filter;
    private final Map<String, String> projection;
    private final boolean scanIndexForward;
    private final boolean consistentRead;
    private final List<String> uniqueBy;
    private final Optional<Integer> limit;

    private DynamoDbQueryPlan(
        String queryId,
        Optional<String> table,
        Optional<String> indexName,
        Map<String, Object> getItemKey,
        Optional<String> partitionKey,
        Optional<Object> partitionValue,
        Optional<String> sortKey,
        Optional<DynamoDbPredicate> sortCondition,
        Map<String, DynamoDbPredicate> filter,
        Map<String, String> projection,
        boolean scanIndexForward,
        boolean consistentRead,
        List<String> uniqueBy,
        Optional<Integer> limit
    ) {
        this.queryId = queryId;
        this.table = table;
        this.indexName = indexName;
        this.getItemKey = Collections.unmodifiableMap(new LinkedHashMap<>(getItemKey));
        this.partitionKey = partitionKey;
        this.partitionValue = partitionValue;
        this.sortKey = sortKey;
        this.sortCondition = sortCondition;
        this.filter = Collections.unmodifiableMap(new LinkedHashMap<>(filter));
        this.projection = Collections.unmodifiableMap(new LinkedHashMap<>(projection));
        this.scanIndexForward = scanIndexForward;
        this.consistentRead = consistentRead;
        this.uniqueBy = List.copyOf(uniqueBy);
        this.limit = limit;
    }

    public static DynamoDbQueryPlan fromGetItem(String queryId, DynamoDbGetItemConfiguration configuration) {
        Objects.requireNonNull(configuration, "configuration must not be null");
        Optional<String> table = validateOptionalTable(configuration.table());
        Map<String, Object> key = configuration.key();
        if (key.isEmpty() || key.size() > 2) {
            throw new IllegalArgumentException(
                "query dynamodb.get.item requires 1 or 2 key attributes (partition key and optional sort key)");
        }
        Map<String, Object> validatedKey = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : key.entrySet()) {
            String attr = validateSingleSegment(entry.getKey(), "dynamodb.key");
            Object value = entry.getValue();
            if (value == null) {
                throw new IllegalArgumentException("dynamodb.key value for '" + attr + "' must not be null");
            }
            if (value instanceof String s && s.isBlank()) {
                throw new IllegalArgumentException("dynamodb.key value for '" + attr + "' must not be blank");
            }
            validatedKey.put(attr, value);
        }
        Map<String, String> projection = validateProjection(configuration.projection().orElse(Map.of()));
        return new DynamoDbQueryPlan(
            queryId,
            table,
            Optional.empty(),
            validatedKey,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Map.of(),
            projection,
            true,
            configuration.consistentRead().orElse(false),
            List.of(),
            Optional.empty());
    }

    public static DynamoDbQueryPlan fromQueryPartition(
        String queryId,
        DynamoDbQueryPartitionConfiguration configuration
    ) {
        Objects.requireNonNull(configuration, "configuration must not be null");
        Optional<String> table = validateOptionalTable(configuration.table());
        Optional<String> indexName = validateOptionalIndex(configuration.indexName());
        Map<String, Object> partition = configuration.partition();
        if (partition.size() != 1) {
            throw new IllegalArgumentException(
                "query dynamodb.partition must declare exactly one partition-key attribute and value");
        }
        Map.Entry<String, Object> partitionEntry = partition.entrySet().iterator().next();
        String partitionKey = validateSingleSegment(partitionEntry.getKey(), "dynamodb.partition");
        Object partitionValue = partitionEntry.getValue();
        if (partitionValue == null) {
            throw new IllegalArgumentException("query dynamodb.partition value must not be null");
        }
        if (partitionValue instanceof String s && s.isBlank()) {
            throw new IllegalArgumentException("query dynamodb.partition value must not be blank");
        }

        Optional<String> sortKey = Optional.empty();
        Optional<DynamoDbPredicate> sortCondition = Optional.empty();
        Map<String, DynamoDbPredicate> rawSortCond = configuration.sortCondition().orElse(Map.of());
        if (!rawSortCond.isEmpty()) {
            if (rawSortCond.size() != 1) {
                throw new IllegalArgumentException(
                    "query dynamodb.sortCondition must declare at most one sort-key attribute and predicate");
            }
            Map.Entry<String, DynamoDbPredicate> entry = rawSortCond.entrySet().iterator().next();
            String skName = validateSingleSegment(entry.getKey(), "dynamodb.sortCondition");
            DynamoDbPredicate predicate = entry.getValue();
            if (predicate == null) {
                throw new IllegalArgumentException(
                    "query dynamodb.sortCondition predicate for '" + skName + "' must not be null");
            }
            if (!DynamoDbPredicate.SORT_KEY_OPERATORS.contains(predicate.operator())) {
                throw new IllegalArgumentException(
                    "query dynamodb.sortCondition operator '" + predicate.operator()
                        + "' is not supported by DynamoDB KeyConditionExpression; supported: "
                        + DynamoDbPredicate.SORT_KEY_OPERATORS);
            }
            sortKey = Optional.of(skName);
            sortCondition = Optional.of(predicate);
        }

        Map<String, DynamoDbPredicate> filter = new LinkedHashMap<>();
        for (Map.Entry<String, DynamoDbPredicate> entry : configuration.filter().orElse(Map.of()).entrySet()) {
            String path = validateDottedPath(entry.getKey(), "dynamodb.filter");
            if (entry.getValue() == null) {
                throw new IllegalArgumentException("dynamodb.filter predicate for '" + path + "' must not be null");
            }
            filter.put(path, entry.getValue());
        }

        Map<String, String> projection = validateProjection(configuration.projection().orElse(Map.of()));

        if (configuration.uniqueBy().isEmpty()) {
            throw new IllegalArgumentException(
                "query dynamodb.uniqueBy must not be empty; declare a unique scalar key tuple for total order (ADR-0019)");
        }
        List<String> uniqueBy = new ArrayList<>(configuration.uniqueBy().size());
        for (String path : configuration.uniqueBy()) {
            uniqueBy.add(validateDottedPath(path, "dynamodb.uniqueBy"));
        }
        if (indexName.isPresent()) {
            // On a GSI, DynamoDB sorts strictly by index keys (partitionKey + index sort key).
            // Require uniqueBy to anchor on the index partition key and, when sortCondition names
            // the index sort key, forbid non-index attributes that would mask non-deterministic GSI ties.
            if (!uniqueBy.contains(partitionKey)) {
                throw new IllegalArgumentException(
                    "query dynamodb.uniqueBy on index '" + indexName.orElseThrow()
                        + "' must include the index partition key '" + partitionKey
                        + "' (do not substitute base-table keys to mask GSI ties; ADR-0019)");
            }
            if (sortKey.isPresent()) {
                Set<String> indexKeys = Set.of(partitionKey, sortKey.orElseThrow());
                for (String path : uniqueBy) {
                    if (!indexKeys.contains(path)) {
                        throw new IllegalArgumentException(
                            "query dynamodb.uniqueBy on index '" + indexName.orElseThrow()
                                + "' must reference only index key attributes " + indexKeys
                                + " (found '" + path + "'); non-index attributes cannot make GSI ties deterministic (ADR-0019)");
                    }
                }
            }
        }

        Optional<Integer> limit = configuration.limit();
        if (limit.isPresent() && limit.orElseThrow() <= 0) {
            throw new IllegalArgumentException("query dynamodb.limit must be positive");
        }

        return new DynamoDbQueryPlan(
            queryId,
            table,
            indexName,
            Map.of(),
            Optional.of(partitionKey),
            Optional.of(partitionValue),
            sortKey,
            sortCondition,
            filter,
            projection,
            configuration.scanIndexForward().orElse(true),
            configuration.consistentRead().orElse(false),
            uniqueBy,
            limit);
    }

    public String queryId() {
        return queryId;
    }

    public Optional<String> table() {
        return table;
    }

    public Map<String, String> projection() {
        return projection;
    }

    public Optional<Integer> streamingLimit() {
        return limit;
    }

    public OrderingGuard orderingGuard() {
        return new OrderingGuard(uniqueBy);
    }

    public GetItemRequest buildGetItemRequest(String tableName, Object input, Class<?> outputType) {
        Objects.requireNonNull(tableName, "tableName must not be null");
        Map<String, AttributeValue> keyMap = new LinkedHashMap<>(getItemKey.size());
        for (Map.Entry<String, Object> entry : getItemKey.entrySet()) {
            keyMap.put(entry.getKey(), resolveKeyAttributeValue(entry.getKey(), entry.getValue(), input));
        }

        ExpressionBuilder expr = new ExpressionBuilder();
        GetItemRequest.Builder builder = GetItemRequest.builder()
            .tableName(tableName)
            .key(keyMap)
            .consistentRead(consistentRead);
        Optional<String> projExpr = buildProjectionExpression(outputType, expr, true);
        projExpr.ifPresent(builder::projectionExpression);
        if (!expr.names().isEmpty()) {
            builder.expressionAttributeNames(expr.names());
        }
        return builder.build();
    }

    public QueryRequest buildQueryRequest(String tableName, Object input, Class<?> outputType) {
        Objects.requireNonNull(tableName, "tableName must not be null");
        ExpressionBuilder expr = new ExpressionBuilder();

        String pkName = partitionKey.orElseThrow(() -> new IllegalStateException("partitionKey is required"));
        AttributeValue pkVal = resolveKeyAttributeValue(pkName, partitionValue.orElseThrow(), input);
        StringBuilder keyCond = new StringBuilder();
        keyCond.append(expr.path(pkName)).append(" = ").append(expr.value(pkVal));

        if (sortCondition.isPresent()) {
            String skName = sortKey.orElseThrow();
            keyCond.append(" AND ").append(renderPredicate(skName, sortCondition.orElseThrow(), input, expr, true));
        }

        QueryRequest.Builder builder = QueryRequest.builder()
            .tableName(tableName)
            .keyConditionExpression(keyCond.toString())
            .scanIndexForward(scanIndexForward)
            .consistentRead(consistentRead);

        indexName.ifPresent(builder::indexName);

        if (!filter.isEmpty()) {
            List<String> clauses = new ArrayList<>(filter.size());
            for (Map.Entry<String, DynamoDbPredicate> entry : filter.entrySet()) {
                clauses.add(renderPredicate(entry.getKey(), entry.getValue(), input, expr, false));
            }
            builder.filterExpression(String.join(" AND ", clauses));
        } else if (limit.isPresent()) {
            // Only forward page limit to DynamoDB when there is no post-query FilterExpression.
            builder.limit(limit.orElseThrow());
        }

        buildProjectionExpression(outputType, expr, false).ifPresent(builder::projectionExpression);
        if (!expr.names().isEmpty()) {
            builder.expressionAttributeNames(expr.names());
        }
        if (!expr.values().isEmpty()) {
            builder.expressionAttributeValues(expr.values());
        }
        return builder.build();
    }

    Optional<String> buildProjectionExpression(
        Class<?> outputType,
        ExpressionBuilder expr,
        boolean includeLookupKeyForExistence
    ) {
        if (projection.isEmpty()) {
            return Optional.empty();
        }
        Set<String> included = new LinkedHashSet<>(projection.values());
        if (outputType != null && outputType.isRecord()) {
            for (var component : outputType.getRecordComponents()) {
                String name = component.getName();
                if (!projection.containsKey(name)) {
                    included.add(name);
                }
            }
        }
        if (includeLookupKeyForExistence && !getItemKey.isEmpty()) {
            // Preserve item existence deterministically even when all projected optional attributes are absent.
            getItemKey.keySet().stream().sorted().forEach(included::add);
        }
        included.addAll(uniqueBy);
        List<String> nonOverlapping = removeCoveredChildPaths(included);
        List<String> rendered = new ArrayList<>(nonOverlapping.size());
        for (String path : nonOverlapping) {
            rendered.add(expr.path(path));
        }
        return Optional.of(String.join(", ", rendered));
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

    private String renderPredicate(
        String fieldPath,
        DynamoDbPredicate predicate,
        Object input,
        ExpressionBuilder expr,
        boolean keyCondition
    ) {
        String nameRef = expr.path(fieldPath);
        return switch (predicate.operator()) {
            case "eq" -> nameRef + " = " + expr.value(resolvePredicateValue(fieldPath, predicate.values().getFirst(), input, keyCondition));
            case "ne" -> nameRef + " <> " + expr.value(resolveScalarValue(fieldPath, predicate.values().getFirst(), input));
            case "lt" -> nameRef + " < " + expr.value(resolvePredicateValue(fieldPath, predicate.values().getFirst(), input, keyCondition));
            case "lte" -> nameRef + " <= " + expr.value(resolvePredicateValue(fieldPath, predicate.values().getFirst(), input, keyCondition));
            case "gt" -> nameRef + " > " + expr.value(resolvePredicateValue(fieldPath, predicate.values().getFirst(), input, keyCondition));
            case "gte" -> nameRef + " >= " + expr.value(resolvePredicateValue(fieldPath, predicate.values().getFirst(), input, keyCondition));
            case "between" -> {
                AttributeValue low = resolveScalarValue(fieldPath, predicate.values().get(0), input);
                AttributeValue high = resolveScalarValue(fieldPath, predicate.values().get(1), input);
                validateBetweenBounds(fieldPath, low, high);
                yield nameRef + " BETWEEN " + expr.value(low) + " AND " + expr.value(high);
            }
            case "beginsWith" -> {
                AttributeValue prefix = resolveScalarValue(fieldPath, predicate.values().getFirst(), input);
                if (prefix.s() == null && prefix.b() == null) {
                    throw new IllegalArgumentException(
                        "DynamoDB predicate 'beginsWith' on '" + fieldPath + "' requires a String or Binary value");
                }
                yield "begins_with(" + nameRef + ", " + expr.value(prefix) + ")";
            }
            case "contains" -> {
                AttributeValue needle = resolveScalarValue(fieldPath, predicate.values().getFirst(), input);
                yield "contains(" + nameRef + ", " + expr.value(needle) + ")";
            }
            case "in" -> {
                List<AttributeValue> items = resolveCollectionValues(predicate.values(), input, fieldPath);
                if (items.size() > MAX_IN_VALUES) {
                    throw new IllegalArgumentException(
                        "DynamoDB predicate 'in' on '" + fieldPath + "' supports at most "
                            + MAX_IN_VALUES + " values (got " + items.size() + ")");
                }
                List<String> placeholders = new ArrayList<>(items.size());
                for (AttributeValue item : items) {
                    placeholders.add(expr.value(item));
                }
                yield nameRef + " IN (" + String.join(", ", placeholders) + ")";
            }
            case "exists" -> {
                boolean wantExists = (Boolean) predicate.values().getFirst();
                yield wantExists ? "attribute_exists(" + nameRef + ")" : "attribute_not_exists(" + nameRef + ")";
            }
            case "isNull" -> {
                // ADR-0016: distinguish explicit DynamoDB NUL from absent attributes.
                boolean wantNull = (Boolean) predicate.values().getFirst();
                String nullTypeRef = expr.value(AttributeValue.fromS("NULL"));
                if (wantNull) {
                    yield "attribute_type(" + nameRef + ", " + nullTypeRef + ")";
                }
                yield "(attribute_exists(" + nameRef + ") AND NOT attribute_type(" + nameRef + ", " + nullTypeRef + "))";
            }
            default -> throw new IllegalArgumentException("Unsupported DynamoDB predicate: " + predicate.operator());
        };
    }

    private AttributeValue resolvePredicateValue(
        String fieldPath,
        Object raw,
        Object input,
        boolean keyCondition
    ) {
        return keyCondition
            ? resolveKeyAttributeValue(fieldPath, raw, input)
            : resolveScalarValue(fieldPath, raw, input);
    }

    private AttributeValue resolveKeyAttributeValue(String keyName, Object raw, Object input) {
        AttributeValue attr = resolveScalarValue(keyName, raw, input);
        if (attr.s() == null && attr.n() == null && attr.b() == null) {
            throw new IllegalArgumentException(
                "DynamoDB key attribute '" + keyName + "' must be a String, Number, or Binary scalar");
        }
        return attr;
    }

    private AttributeValue resolveScalarValue(String fieldPath, Object raw, Object input) {
        Object bound = bindRawValue(raw, input);
        while (bound instanceof Optional<?> opt) {
            bound = opt.orElse(null);
        }
        if (bound == null) {
            throw new IllegalArgumentException(
                "DynamoDB predicate value on '" + fieldPath
                    + "' must not resolve to null or Optional.empty(); use 'exists' or 'isNull' (ADR-0016)");
        }
        return toScalarAttributeValue(bound, fieldPath);
    }

    private List<AttributeValue> resolveCollectionValues(List<Object> rawValues, Object input, String fieldPath) {
        if (rawValues.size() == 1 && isInputReference(rawValues.getFirst())) {
            Object bound = bindRawValue(rawValues.getFirst(), input);
            while (bound instanceof Optional<?> opt) {
                bound = opt.orElse(null);
            }
            if (bound == null) {
                throw new IllegalArgumentException(
                    "DynamoDB predicate 'in' on '" + fieldPath + "' must not bind to null or Optional.empty()");
            }
            if (bound instanceof Collection<?> collection) {
                if (collection.isEmpty()) {
                    throw new IllegalArgumentException(
                        "DynamoDB predicate 'in' on '" + fieldPath + "' must not bind to an empty collection");
                }
                List<AttributeValue> items = new ArrayList<>(collection.size());
                for (Object item : collection) {
                    items.add(resolveScalarElement(item, fieldPath));
                }
                return items;
            }
            if (bound.getClass().isArray() && !(bound instanceof byte[])) {
                int len = Array.getLength(bound);
                if (len == 0) {
                    throw new IllegalArgumentException(
                        "DynamoDB predicate 'in' on '" + fieldPath + "' must not bind to an empty array");
                }
                List<AttributeValue> items = new ArrayList<>(len);
                for (int i = 0; i < len; i++) {
                    items.add(resolveScalarElement(Array.get(bound, i), fieldPath));
                }
                return items;
            }
            return List.of(resolveScalarElement(bound, fieldPath));
        }
        List<AttributeValue> items = new ArrayList<>(rawValues.size());
        for (Object raw : rawValues) {
            items.add(resolveScalarElement(bindRawValue(raw, input), fieldPath));
        }
        return items;
    }

    private static AttributeValue resolveScalarElement(Object raw, String fieldPath) {
        Object value = raw;
        while (value instanceof Optional<?> opt) {
            value = opt.orElse(null);
        }
        if (value == null) {
            throw new IllegalArgumentException(
                "DynamoDB predicate 'in' on '" + fieldPath + "' must not contain null or Optional.empty() elements");
        }
        return toScalarAttributeValue(value, fieldPath);
    }

    private static AttributeValue toScalarAttributeValue(Object value, String fieldPath) {
        if (value instanceof Map<?, ?> || value instanceof Collection<?> || value instanceof AttributeValue
            || (value.getClass().isArray() && !(value instanceof byte[]))) {
            throw new IllegalArgumentException(
                "DynamoDB scalar predicate value on '" + fieldPath
                    + "' must not be a map, collection, array, or raw AttributeValue: "
                    + value.getClass().getName());
        }
        if (value instanceof String s) {
            return AttributeValue.fromS(s);
        }
        if (value instanceof Boolean b) {
            return AttributeValue.fromBool(b);
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer) {
            return AttributeValue.fromN(Integer.toString(((Number) value).intValue()));
        }
        if (value instanceof Long l) {
            return AttributeValue.fromN(Long.toString(l));
        }
        if (value instanceof Float f) {
            if (!Float.isFinite(f)) {
                throw new IllegalArgumentException("Non-finite float value on '" + fieldPath + "'");
            }
            return AttributeValue.fromN(Float.toString(f));
        }
        if (value instanceof Double d) {
            if (!Double.isFinite(d)) {
                throw new IllegalArgumentException("Non-finite double value on '" + fieldPath + "'");
            }
            return AttributeValue.fromN(Double.toString(d));
        }
        if (value instanceof BigDecimal bd) {
            return AttributeValue.fromN(bd.toPlainString());
        }
        if (value instanceof BigInteger bi) {
            return AttributeValue.fromN(bi.toString());
        }
        if (value instanceof Instant
            || value instanceof LocalDate
            || value instanceof LocalDateTime
            || value instanceof OffsetDateTime
            || value instanceof UUID
            || value instanceof Path) {
            return AttributeValue.fromS(value.toString());
        }
        if (value instanceof Currency currency) {
            return AttributeValue.fromS(currency.getCurrencyCode());
        }
        if (value instanceof Enum<?> e) {
            return AttributeValue.fromS(e.name());
        }
        if (value instanceof byte[] bytes) {
            return AttributeValue.fromB(SdkBytes.fromByteArray(bytes));
        }
        throw new IllegalArgumentException(
            "Unsupported DynamoDB query value type on '" + fieldPath + "': " + value.getClass().getName());
    }

    private static void validateBetweenBounds(String fieldPath, AttributeValue low, AttributeValue high) {
        if (low.s() != null && high.s() != null) {
            // DynamoDB orders String attributes by unsigned UTF-8 byte sequence, not UTF-16 code units.
            if (Arrays.compareUnsigned(
                low.s().getBytes(StandardCharsets.UTF_8),
                high.s().getBytes(StandardCharsets.UTF_8)) > 0) {
                throw new IllegalArgumentException(
                    "DynamoDB predicate 'between' on '" + fieldPath + "' has inverted String bounds");
            }
            return;
        }
        if (low.n() != null && high.n() != null) {
            if (new BigDecimal(low.n()).compareTo(new BigDecimal(high.n())) > 0) {
                throw new IllegalArgumentException(
                    "DynamoDB predicate 'between' on '" + fieldPath + "' has inverted numeric bounds");
            }
            return;
        }
        if (low.b() != null && high.b() != null) {
            if (Arrays.compareUnsigned(low.b().asByteArray(), high.b().asByteArray()) > 0) {
                throw new IllegalArgumentException(
                    "DynamoDB predicate 'between' on '" + fieldPath + "' has inverted binary bounds");
            }
            return;
        }
        throw new IllegalArgumentException(
            "DynamoDB predicate 'between' on '" + fieldPath + "' requires matching String, Number, or Binary bounds");
    }

    private Object bindRawValue(Object raw, Object input) {
        if (!isInputReference(raw)) {
            return raw;
        }
        String path = ((String) raw).substring(INPUT_PREFIX.length());
        validateDottedPath(path, "dynamodb input reference");
        return readInputProperty(input, path).orElse(null);
    }

    private static boolean isInputReference(Object raw) {
        return raw instanceof String text && text.startsWith(INPUT_PREFIX);
    }

    private static Optional<Object> readInputProperty(Object input, String dottedPath) {
        Object current = input;
        for (String segment : dottedPath.split("\\.")) {
            if (current == null) {
                return Optional.empty();
            }
            if (current instanceof Optional<?> opt) {
                current = opt.orElse(null);
                if (current == null) {
                    return Optional.empty();
                }
            }
            if (current instanceof Map<?, ?> map) {
                current = map.get(segment);
                continue;
            }
            current = readBeanOrRecordProperty(current, segment);
        }
        return Optional.ofNullable(current);
    }

    private static Object readBeanOrRecordProperty(Object target, String propertyName) {
        Class<?> type = target.getClass();
        String capitalized = Character.toUpperCase(propertyName.charAt(0)) + propertyName.substring(1);
        for (String candidate : List.of(propertyName, "get" + capitalized, "is" + capitalized)) {
            try {
                Method method = type.getMethod(candidate);
                if (method.getParameterCount() == 0 && method.getReturnType() != void.class) {
                    if (!method.trySetAccessible()) {
                        throw new IllegalStateException(
                            "Input accessor '" + candidate + "' on '" + type.getName()
                                + "' is not accessible for DynamoDB query binding");
                    }
                    return method.invoke(target);
                }
            } catch (NoSuchMethodException ignored) {
                // try next accessor convention
            } catch (ReflectiveOperationException failure) {
                throw new IllegalStateException(
                    "Failed to read input property '" + propertyName + "' from " + type.getName(), failure);
            }
        }
        throw new IllegalArgumentException(
            "Input type '" + type.getName() + "' has no readable property '" + propertyName + "'");
    }

    static String validateTableName(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("DynamoDB table name must not be blank");
        }
        String trimmed = raw.trim();
        if (!TABLE_OR_INDEX_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException(
                "Invalid DynamoDB table name '" + trimmed + "': expected 3..255 characters matching [A-Za-z0-9_.-]");
        }
        return trimmed;
    }

    private static Optional<String> validateOptionalTable(Optional<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Optional.empty();
        }
        String trimmed = raw.get().trim();
        if (trimmed.isBlank()) {
            return Optional.empty();
        }
        return Optional.of(validateTableName(trimmed));
    }

    private static Optional<String> validateOptionalIndex(Optional<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Optional.empty();
        }
        String trimmed = raw.get().trim();
        if (trimmed.isBlank()) {
            return Optional.empty();
        }
        if (!TABLE_OR_INDEX_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException(
                "Invalid DynamoDB index name '" + trimmed + "': expected 3..255 characters matching [A-Za-z0-9_.-]");
        }
        return Optional.of(trimmed);
    }

    private static Map<String, String> validateProjection(Map<String, String> raw) {
        Map<String, String> validated = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : raw.entrySet()) {
            String target = validateSingleSegment(entry.getKey(), "dynamodb.projection target");
            String source = validateDottedPath(entry.getValue(), "dynamodb.projection source");
            validated.put(target, source);
        }
        return validated;
    }

    private static String validateSingleSegment(String value, String label) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(label + " must not be blank");
        }
        String trimmed = value.trim();
        if (!PATH_SEGMENT_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException(
                "Invalid " + label + " '" + value + "': expected [A-Za-z_][A-Za-z0-9_-]*");
        }
        return trimmed;
    }

    private static String validateDottedPath(String value, String label) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(label + " must not be blank");
        }
        String trimmed = value.trim();
        String[] segments = trimmed.split("\\.", -1);
        for (String segment : segments) {
            if (!PATH_SEGMENT_PATTERN.matcher(segment).matches()) {
                throw new IllegalArgumentException(
                    "Invalid " + label + " path '" + value + "': segment '" + segment
                        + "' must match [A-Za-z_][A-Za-z0-9_-]*");
            }
        }
        return trimmed;
    }

    static final class ExpressionBuilder {
        private final Map<String, String> nameToPlaceholder = new LinkedHashMap<>();
        private final Map<String, String> names = new LinkedHashMap<>();
        private final Map<String, AttributeValue> values = new LinkedHashMap<>();
        private int valueCounter;

        String path(String dottedPath) {
            String[] segments = dottedPath.split("\\.");
            StringBuilder out = new StringBuilder();
            for (int i = 0; i < segments.length; i++) {
                if (i > 0) {
                    out.append('.');
                }
                String seg = segments[i];
                String placeholder = nameToPlaceholder.computeIfAbsent(seg, key -> {
                    String token = "#n" + nameToPlaceholder.size();
                    names.put(token, key);
                    return token;
                });
                out.append(placeholder);
            }
            return out.toString();
        }

        String value(AttributeValue attr) {
            String token = ":v" + (valueCounter++);
            values.put(token, attr);
            return token;
        }

        Map<String, String> names() {
            return Collections.unmodifiableMap(names);
        }

        Map<String, AttributeValue> values() {
            return Collections.unmodifiableMap(values);
        }
    }

    /**
     * Enforces ADR-0019 total-order uniqueness across streamed DynamoDB partition items in O(1)
     * memory by requiring every declared {@code uniqueBy} path to resolve to a non-null scalar
     * attribute and rejecting consecutive duplicate tuples (items in a DynamoDB partition/index
     * stream arrive ordered by key, so equal index-key ties are strictly adjacent).
     */
    public static final class OrderingGuard {
        private final List<String> uniquePaths;
        private List<String> previousTuple;

        OrderingGuard(List<String> uniquePaths) {
            this.uniquePaths = List.copyOf(uniquePaths);
        }

        public void validateNext(Map<String, AttributeValue> item) {
            Objects.requireNonNull(item, "item must not be null");
            List<String> tuple = new ArrayList<>(uniquePaths.size());
            for (String path : uniquePaths) {
                Optional<AttributeValue> raw = DynamoDbItemProjector.readPath(item, path);
                if (raw.isEmpty()) {
                    throw new IllegalStateException(
                        "DynamoDB streaming query uniqueBy field '" + path
                            + "' is missing or null on returned item; total order cannot be guaranteed (ADR-0019)");
                }
                tuple.add(canonicalScalarKey(raw.orElseThrow(), path));
            }
            List<String> current = List.copyOf(tuple);
            if (current.equals(previousTuple)) {
                throw new IllegalStateException(
                    "DynamoDB streaming query observed duplicate uniqueBy tuple " + current
                        + " for keys " + uniquePaths + "; total order is violated (ADR-0019)");
            }
            previousTuple = current;
        }

        private static String canonicalScalarKey(AttributeValue attr, String path) {
            if (attr.s() != null) {
                return "S:" + attr.s();
            }
            if (attr.n() != null) {
                return "N:" + new BigDecimal(attr.n()).stripTrailingZeros().toPlainString();
            }
            if (attr.bool() != null) {
                return "BOOL:" + attr.bool();
            }
            if (attr.b() != null) {
                return "B:" + java.util.Base64.getEncoder().encodeToString(attr.b().asByteArray());
            }
            throw new IllegalStateException(
                "DynamoDB streaming query uniqueBy field '" + path
                    + "' must resolve to a scalar attribute (String, Number, Boolean, or Binary)");
        }
    }
}
