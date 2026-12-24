package org.pipelineframework.connector.query.mongodb;

import java.lang.reflect.Constructor;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Currency;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

/**
 * Projects BSON {@link Document} instances into canonical TPF output records for
 * {@code mongodb.query} operations (ADR-0104).
 */
public final class MongoDocumentProjector {
    private MongoDocumentProjector() {
    }

    /**
     * Projects a MongoDB {@link Document} onto {@code outputType} using explicit {@code projection}
     * mappings (record component name -> dotted BSON field path) with direct component-name fallback.
     *
     * <p>When a record declares an {@code id} component without an explicit projection mapping and
     * the document does not contain an {@code id} field, {@code _id} is read automatically so
     * snapshots written by {@code persistence-mongodb-plugin} project cleanly without boilerplate.</p>
     */
    public static <O> O project(Document document, Class<O> outputType, Map<String, String> projection) {
        Objects.requireNonNull(document, "MongoDB query document must not be null");
        Objects.requireNonNull(outputType, "MongoDB query outputType must not be null");
        Objects.requireNonNull(projection, "MongoDB query projection must not be null");

        if (outputType == Document.class) {
            return outputType.cast(document);
        }
        if (!outputType.isRecord()) {
            throw new IllegalArgumentException(
                "MongoDB query output must be a Java record or org.bson.Document in v1: " + outputType.getName());
        }
        return projectRecord(document, outputType, projection);
    }

    /**
     * Reads a dotted BSON path from a {@link Document}, returning {@link Optional#empty()} when any
     * segment is absent, not a nested document, or explicitly {@code null}.
     */
    static Optional<Object> readPath(Document document, String dottedPath) {
        Objects.requireNonNull(document, "document must not be null");
        if (dottedPath == null || dottedPath.isBlank()) {
            return Optional.empty();
        }
        Object current = document;
        for (String segment : dottedPath.split("\\.")) {
            if (!(current instanceof Map<?, ?> map)) {
                return Optional.empty();
            }
            if (!map.containsKey(segment)) {
                return Optional.empty();
            }
            current = map.get(segment);
            if (current == null) {
                return Optional.empty();
            }
        }
        return Optional.of(current);
    }

    private static <O> O projectRecord(Document document, Class<O> recordType, Map<String, String> projection) {
        try {
            RecordComponent[] components = recordType.getRecordComponents();
            Class<?>[] parameterTypes = new Class<?>[components.length];
            Object[] arguments = new Object[components.length];
            for (int i = 0; i < components.length; i++) {
                RecordComponent component = components[i];
                parameterTypes[i] = component.getType();
                String componentName = component.getName();
                boolean explicitMapping = projection.containsKey(componentName);
                String sourcePath = explicitMapping ? projection.get(componentName) : componentName;
                String effectivePath = sourcePath;
                Optional<Object> raw = readPath(document, sourcePath);
                if (raw.isEmpty()
                    && !explicitMapping
                    && "id".equals(componentName)
                    && !document.containsKey("id")) {
                    effectivePath = "_id";
                    raw = readPath(document, effectivePath);
                }
                if (component.getType() == Optional.class) {
                    Type elementType = singleTypeArgument(component.getGenericType()).orElse(Object.class);
                    final String resolvedPath = effectivePath;
                    arguments[i] = raw.map(value -> convertValue(value, elementType, resolvedPath));
                } else {
                    final String resolvedPath = effectivePath;
                    Object present = raw.orElseThrow(() -> new IllegalArgumentException(
                        "MongoDB query projection field '" + resolvedPath + "' for component '"
                            + componentName + "' must not be null or absent"));
                    arguments[i] = convertValue(present, component.getGenericType(), resolvedPath);
                }
            }
            Constructor<O> constructor = recordType.getDeclaredConstructor(parameterTypes);
            constructor.setAccessible(true);
            return constructor.newInstance(arguments);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException("Failed to project MongoDB query output as " + recordType.getName(), ex);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Object convertValue(Object raw, Type targetType, String path) {
        Class<?> rawClass = rawClassOf(targetType);
        if (rawClass == Object.class) {
            return raw;
        }
        if (rawClass == Optional.class) {
            Type inner = singleTypeArgument(targetType).orElse(Object.class);
            return Optional.of(convertValue(raw, inner, path));
        }
        if (rawClass == Document.class) {
            if (raw instanceof Document doc) {
                return doc;
            }
            if (raw instanceof Map<?, ?> map) {
                return toDocument(map, path);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass.isRecord()) {
            if (rawClass.getTypeParameters().length > 0) {
                throw new IllegalArgumentException(
                    "MongoDB query nested generic record '" + rawClass.getName() + "' at '" + path + "' is not supported in v1");
            }
            if (raw instanceof Document doc) {
                return projectRecord(doc, rawClass, Map.of());
            }
            if (raw instanceof Map<?, ?> map) {
                return projectRecord(toDocument(map, path), rawClass, Map.of());
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (List.class.isAssignableFrom(rawClass) || Collection.class == rawClass) {
            return convertList(raw, targetType, path);
        }
        if (Set.class.isAssignableFrom(rawClass)) {
            return convertSet(raw, targetType, path);
        }
        if (Map.class.isAssignableFrom(rawClass)) {
            return convertMap(raw, targetType, path);
        }
        if (rawClass == String.class) {
            if (raw instanceof String s) {
                return s;
            }
            if (raw instanceof ObjectId oid) {
                return oid.toHexString();
            }
            if (raw instanceof UUID uuid) {
                return uuid.toString();
            }
            if (raw instanceof Enum<?> e) {
                return e.name();
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == ObjectId.class) {
            if (raw instanceof ObjectId oid) {
                return oid;
            }
            if (raw instanceof String s) {
                return new ObjectId(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == boolean.class || rawClass == Boolean.class) {
            if (raw instanceof Boolean b) {
                return b;
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == int.class || rawClass == Integer.class) {
            return toInt(raw, path);
        }
        if (rawClass == long.class || rawClass == Long.class) {
            return toLong(raw, path);
        }
        if (rawClass == double.class || rawClass == Double.class) {
            return toDouble(raw, path);
        }
        if (rawClass == float.class || rawClass == Float.class) {
            return toFloat(raw, path);
        }
        if (rawClass == short.class || rawClass == Short.class) {
            return toShort(raw, path);
        }
        if (rawClass == byte.class || rawClass == Byte.class) {
            return toByte(raw, path);
        }
        if (rawClass == BigDecimal.class) {
            if (raw instanceof BigDecimal bd) {
                return bd;
            }
            if (raw instanceof Decimal128 d128) {
                return d128.bigDecimalValue();
            }
            if (raw instanceof BigInteger bi) {
                return new BigDecimal(bi);
            }
            if (raw instanceof Integer || raw instanceof Long || raw instanceof Short || raw instanceof Byte) {
                return BigDecimal.valueOf(((Number) raw).longValue());
            }
            if (raw instanceof Float f) {
                return new BigDecimal(Float.toString(f));
            }
            if (raw instanceof Number n) {
                return BigDecimal.valueOf(n.doubleValue());
            }
            if (raw instanceof String s) {
                return new BigDecimal(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == BigInteger.class) {
            if (raw instanceof BigInteger bi) {
                return bi;
            }
            if (raw instanceof Decimal128 d128) {
                return d128.bigDecimalValue().toBigIntegerExact();
            }
            if (raw instanceof Integer || raw instanceof Long || raw instanceof Short || raw instanceof Byte) {
                return BigInteger.valueOf(((Number) raw).longValue());
            }
            if (raw instanceof String s) {
                return new BigInteger(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == Instant.class) {
            if (raw instanceof Instant instant) {
                return instant;
            }
            if (raw instanceof Date date) {
                return date.toInstant();
            }
            if (raw instanceof String s) {
                return Instant.parse(s);
            }
            if (raw instanceof Long epochMillis) {
                return Instant.ofEpochMilli(epochMillis);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == LocalDate.class) {
            if (raw instanceof LocalDate date) {
                return date;
            }
            if (raw instanceof String s) {
                return LocalDate.parse(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == LocalDateTime.class) {
            if (raw instanceof LocalDateTime dt) {
                return dt;
            }
            if (raw instanceof String s) {
                return LocalDateTime.parse(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == OffsetDateTime.class) {
            if (raw instanceof OffsetDateTime odt) {
                return odt;
            }
            if (raw instanceof String s) {
                return OffsetDateTime.parse(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == UUID.class) {
            if (raw instanceof UUID uuid) {
                return uuid;
            }
            if (raw instanceof String s) {
                return UUID.fromString(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == Currency.class) {
            if (raw instanceof Currency c) {
                return c;
            }
            if (raw instanceof String s) {
                return Currency.getInstance(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == Path.class) {
            if (raw instanceof Path p) {
                return p;
            }
            if (raw instanceof String s) {
                return Path.of(s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass == byte[].class) {
            if (raw instanceof byte[] bytes) {
                return bytes.clone();
            }
            if (raw instanceof Binary binary) {
                return binary.getData().clone();
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass.isEnum()) {
            if (rawClass.isInstance(raw)) {
                return raw;
            }
            if (raw instanceof String s) {
                return Enum.valueOf((Class<Enum>) rawClass, s);
            }
            throw typeMismatch(path, raw, rawClass);
        }
        if (rawClass.isInstance(raw)) {
            return raw;
        }
        throw typeMismatch(path, raw, rawClass);
    }

    private static List<Object> convertList(Object raw, Type targetType, String path) {
        if (!(raw instanceof Collection<?> items)) {
            throw typeMismatch(path, raw, List.class);
        }
        Type elementType = singleTypeArgument(targetType).orElse(Object.class);
        List<Object> converted = new ArrayList<>(items.size());
        int idx = 0;
        for (Object item : items) {
            if (item == null) {
                throw new IllegalArgumentException(
                    "MongoDB query list element at '" + path + "[" + idx + "]' must not be null");
            }
            converted.add(convertValue(item, elementType, path + "[" + idx + "]"));
            idx++;
        }
        return Collections.unmodifiableList(converted);
    }

    private static Set<Object> convertSet(Object raw, Type targetType, String path) {
        if (!(raw instanceof Collection<?> items)) {
            throw typeMismatch(path, raw, Set.class);
        }
        Type elementType = singleTypeArgument(targetType).orElse(Object.class);
        Set<Object> converted = new LinkedHashSet<>(items.size());
        int idx = 0;
        for (Object item : items) {
            if (item == null) {
                throw new IllegalArgumentException(
                    "MongoDB query set element at '" + path + "[" + idx + "]' must not be null");
            }
            converted.add(convertValue(item, elementType, path + "[" + idx + "]"));
            idx++;
        }
        return Collections.unmodifiableSet(converted);
    }

    private static Map<String, Object> convertMap(Object raw, Type targetType, String path) {
        if (!(raw instanceof Map<?, ?> entries)) {
            throw typeMismatch(path, raw, Map.class);
        }
        if (targetType instanceof ParameterizedType pt && pt.getActualTypeArguments().length == 2) {
            Type keyArg = pt.getActualTypeArguments()[0];
            if (keyArg instanceof java.lang.reflect.WildcardType wildcard) {
                Type[] lower = wildcard.getLowerBounds();
                if (lower.length > 0 && !rawClassOf(lower[0]).isAssignableFrom(String.class)) {
                    throw new IllegalArgumentException(
                        "MongoDB query map at '" + path + "' requires String-compatible keys, declared key bound is "
                            + keyArg.getTypeName());
                }
                Type[] upper = wildcard.getUpperBounds();
                if (upper.length > 0 && !rawClassOf(upper[0]).isAssignableFrom(String.class)) {
                    throw new IllegalArgumentException(
                        "MongoDB query map at '" + path + "' requires String-compatible keys, declared key bound is "
                            + keyArg.getTypeName());
                }
            } else {
                Class<?> keyClass = rawClassOf(keyArg);
                if (!keyClass.isAssignableFrom(String.class)) {
                    throw new IllegalArgumentException(
                        "MongoDB query map at '" + path + "' requires String keys, declared key type is "
                            + keyClass.getName());
                }
            }
        }
        Type valueType = secondTypeArgument(targetType).orElse(Object.class);
        Map<String, Object> converted = new LinkedHashMap<>(entries.size());
        for (Map.Entry<?, ?> entry : entries.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw new IllegalArgumentException(
                    "MongoDB query map at '" + path + "' requires String keys, got " + entry.getKey());
            }
            if (entry.getValue() == null) {
                throw new IllegalArgumentException(
                    "MongoDB query map entry '" + path + "." + key + "' must not be null");
            }
            converted.put(key, convertValue(entry.getValue(), valueType, path + "." + key));
        }
        return Collections.unmodifiableMap(converted);
    }

    private static Document toDocument(Map<?, ?> map, String path) {
        Document document = new Document();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw new IllegalArgumentException(
                    "MongoDB nested document at '" + path + "' requires String keys, got " + entry.getKey());
            }
            document.put(key, entry.getValue());
        }
        return document;
    }

    private static int toInt(Object raw, String path) {
        if (raw instanceof Integer i) {
            return i;
        }
        if (raw instanceof Short || raw instanceof Byte) {
            return ((Number) raw).intValue();
        }
        if (raw instanceof Long l) {
            return Math.toIntExact(l);
        }
        if (raw instanceof Decimal128 d128) {
            return d128.bigDecimalValue().intValueExact();
        }
        throw typeMismatch(path, raw, Integer.class);
    }

    private static long toLong(Object raw, String path) {
        if (raw instanceof Long l) {
            return l;
        }
        if (raw instanceof Integer || raw instanceof Short || raw instanceof Byte) {
            return ((Number) raw).longValue();
        }
        if (raw instanceof Decimal128 d128) {
            return d128.bigDecimalValue().longValueExact();
        }
        throw typeMismatch(path, raw, Long.class);
    }

    private static double toDouble(Object raw, String path) {
        if (raw instanceof Double d) {
            return d;
        }
        if (raw instanceof Decimal128 d128) {
            return d128.doubleValue();
        }
        if (raw instanceof Number n) {
            return n.doubleValue();
        }
        throw typeMismatch(path, raw, Double.class);
    }

    private static float toFloat(Object raw, String path) {
        if (raw instanceof Float f) {
            return f;
        }
        if (raw instanceof Decimal128 d128) {
            return d128.floatValue();
        }
        if (raw instanceof Number n) {
            return n.floatValue();
        }
        throw typeMismatch(path, raw, Float.class);
    }

    private static short toShort(Object raw, String path) {
        if (raw instanceof Short s) {
            return s;
        }
        if (raw instanceof Byte b) {
            return b;
        }
        if (raw instanceof Integer || raw instanceof Long) {
            long val = ((Number) raw).longValue();
            if (val < Short.MIN_VALUE || val > Short.MAX_VALUE) {
                throw new IllegalArgumentException("Value out of short range at '" + path + "': " + val);
            }
            return (short) val;
        }
        if (raw instanceof Decimal128 d128) {
            return d128.bigDecimalValue().shortValueExact();
        }
        throw typeMismatch(path, raw, Short.class);
    }

    private static byte toByte(Object raw, String path) {
        if (raw instanceof Byte b) {
            return b;
        }
        if (raw instanceof Integer || raw instanceof Long || raw instanceof Short) {
            long val = ((Number) raw).longValue();
            if (val < Byte.MIN_VALUE || val > Byte.MAX_VALUE) {
                throw new IllegalArgumentException("Value out of byte range at '" + path + "': " + val);
            }
            return (byte) val;
        }
        if (raw instanceof Decimal128 d128) {
            return d128.bigDecimalValue().byteValueExact();
        }
        throw typeMismatch(path, raw, Byte.class);
    }

    private static Class<?> rawClassOf(Type type) {
        if (type instanceof Class<?> c) {
            return c;
        }
        if (type instanceof ParameterizedType pt && pt.getRawType() instanceof Class<?> c) {
            return c;
        }
        return Object.class;
    }

    private static Optional<Type> singleTypeArgument(Type type) {
        if (type instanceof ParameterizedType pt && pt.getActualTypeArguments().length == 1) {
            return Optional.of(pt.getActualTypeArguments()[0]);
        }
        return Optional.empty();
    }

    private static Optional<Type> secondTypeArgument(Type type) {
        if (type instanceof ParameterizedType pt && pt.getActualTypeArguments().length == 2) {
            return Optional.of(pt.getActualTypeArguments()[1]);
        }
        return Optional.empty();
    }

    private static IllegalArgumentException typeMismatch(String path, Object raw, Class<?> expected) {
        return new IllegalArgumentException(
            "MongoDB query field '" + path + "' cannot convert value of type "
                + raw.getClass().getName() + " to " + expected.getName());
    }
}
