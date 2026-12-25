package org.pipelineframework.connector.query.dynamodb;

import java.lang.reflect.Constructor;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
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

import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

/**
 * Projects AWS DynamoDB {@code Map<String, AttributeValue>} items into canonical TPF Java records
 * (or raw maps) for {@code dynamodb.query@1} operations (ADR-0105).
 */
public final class DynamoDbItemProjector {
    private DynamoDbItemProjector() {
    }

    public static <O> O project(
        Map<String, AttributeValue> item,
        Class<O> outputType,
        Map<String, String> projection
    ) {
        Objects.requireNonNull(item, "DynamoDB query item must not be null");
        Objects.requireNonNull(outputType, "DynamoDB query outputType must not be null");
        Objects.requireNonNull(projection, "DynamoDB query projection must not be null");

        if (outputType == Map.class) {
            return outputType.cast(Collections.unmodifiableMap(new LinkedHashMap<>(item)));
        }
        if (!outputType.isRecord()) {
            throw new IllegalArgumentException(
                "DynamoDB query output must be a Java record or java.util.Map in v1: " + outputType.getName());
        }
        return projectRecord(item, outputType, projection);
    }

    /**
     * Reads a dotted attribute path from a DynamoDB item map, returning {@link Optional#empty()}
     * when any segment is absent, not a nested map, or explicitly {@code NUL}.
     */
    static Optional<AttributeValue> readPath(Map<String, AttributeValue> item, String dottedPath) {
        Objects.requireNonNull(item, "item must not be null");
        if (dottedPath == null || dottedPath.isBlank()) {
            return Optional.empty();
        }
        String[] segments = dottedPath.split("\\.");
        Map<String, AttributeValue> currentMap = item;
        for (int i = 0; i < segments.length; i++) {
            AttributeValue next = currentMap.get(segments[i]);
            if (next == null || Boolean.TRUE.equals(next.nul())) {
                return Optional.empty();
            }
            if (i + 1 == segments.length) {
                return Optional.of(next);
            }
            if (!next.hasM()) {
                return Optional.empty();
            }
            currentMap = next.m();
        }
        return Optional.empty();
    }

    private static <O> O projectRecord(
        Map<String, AttributeValue> item,
        Class<O> recordType,
        Map<String, String> projection
    ) {
        try {
            RecordComponent[] components = recordType.getRecordComponents();
            Class<?>[] parameterTypes = new Class<?>[components.length];
            Object[] arguments = new Object[components.length];
            for (int i = 0; i < components.length; i++) {
                RecordComponent component = components[i];
                parameterTypes[i] = component.getType();
                String componentName = component.getName();
                String sourcePath = projection.getOrDefault(componentName, componentName);
                Optional<AttributeValue> raw = readPath(item, sourcePath);
                if (component.getType() == Optional.class) {
                    Type elementType = singleTypeArgument(component.getGenericType()).orElse(Object.class);
                    arguments[i] = raw.map(val -> convertValue(val, elementType, sourcePath));
                } else {
                    AttributeValue present = raw.orElseThrow(() -> new IllegalArgumentException(
                        "DynamoDB query projection field '" + sourcePath + "' for component '"
                            + componentName + "' must not be null or absent"));
                    arguments[i] = convertValue(present, component.getGenericType(), sourcePath);
                }
            }
            Constructor<O> constructor = recordType.getDeclaredConstructor(parameterTypes);
            constructor.setAccessible(true);
            return constructor.newInstance(arguments);
        } catch (ReflectiveOperationException ex) {
            throw new IllegalStateException("Failed to project DynamoDB query output as " + recordType.getName(), ex);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Object convertValue(AttributeValue attr, Type targetType, String path) {
        Type effectiveType = resolveWildcardTarget(targetType, path);
        Class<?> rawClass = rawClassOf(effectiveType);
        if (rawClass == AttributeValue.class) {
            return attr;
        }
        if (rawClass == Object.class) {
            return toPlainObject(attr);
        }
        if (rawClass == Optional.class) {
            Type inner = singleTypeArgument(effectiveType).orElse(Object.class);
            return Optional.of(convertValue(attr, inner, path));
        }
        if (rawClass.isRecord()) {
            if (rawClass.getTypeParameters().length > 0) {
                throw new IllegalArgumentException(
                    "DynamoDB query nested generic record '" + rawClass.getName()
                        + "' at '" + path + "' is not supported in v1");
            }
            if (!attr.hasM()) {
                throw typeMismatch(path, attr, rawClass);
            }
            return projectRecord(attr.m(), rawClass, Map.of());
        }
        if (List.class.isAssignableFrom(rawClass) || Collection.class == rawClass) {
            return convertList(attr, effectiveType, path);
        }
        if (Set.class.isAssignableFrom(rawClass)) {
            return convertSet(attr, effectiveType, path);
        }
        if (Map.class.isAssignableFrom(rawClass)) {
            return convertMap(attr, effectiveType, path);
        }
        if (rawClass == String.class) {
            if (attr.s() != null) {
                return attr.s();
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == boolean.class || rawClass == Boolean.class) {
            if (attr.bool() != null) {
                return attr.bool();
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == int.class || rawClass == Integer.class) {
            return toBigDecimal(attr, path, rawClass).intValueExact();
        }
        if (rawClass == long.class || rawClass == Long.class) {
            return toBigDecimal(attr, path, rawClass).longValueExact();
        }
        if (rawClass == short.class || rawClass == Short.class) {
            return toBigDecimal(attr, path, rawClass).shortValueExact();
        }
        if (rawClass == byte.class || rawClass == Byte.class) {
            return toBigDecimal(attr, path, rawClass).byteValueExact();
        }
        if (rawClass == double.class || rawClass == Double.class) {
            return toFiniteDouble(attr, path, rawClass);
        }
        if (rawClass == float.class || rawClass == Float.class) {
            return toFiniteFloat(attr, path, rawClass);
        }
        if (rawClass == BigDecimal.class) {
            if (attr.n() != null) {
                return new BigDecimal(attr.n());
            }
            if (attr.s() != null) {
                return new BigDecimal(attr.s());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == BigInteger.class) {
            if (attr.n() != null) {
                return new BigDecimal(attr.n()).toBigIntegerExact();
            }
            if (attr.s() != null) {
                return new BigInteger(attr.s());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == Instant.class) {
            if (attr.s() != null) {
                return Instant.parse(attr.s());
            }
            if (attr.n() != null) {
                // Supports @SnapshotTtl epoch-seconds numeric attributes seamlessly (ADR-0105).
                return Instant.ofEpochSecond(new BigDecimal(attr.n()).longValueExact());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == OffsetDateTime.class) {
            if (attr.s() != null) {
                return OffsetDateTime.parse(attr.s());
            }
            if (attr.n() != null) {
                return Instant.ofEpochSecond(new BigDecimal(attr.n()).longValueExact()).atOffset(ZoneOffset.UTC);
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == LocalDate.class) {
            if (attr.s() != null) {
                return LocalDate.parse(attr.s());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == LocalDateTime.class) {
            if (attr.s() != null) {
                return LocalDateTime.parse(attr.s());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == UUID.class) {
            if (attr.s() != null) {
                return UUID.fromString(attr.s());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == Currency.class) {
            if (attr.s() != null) {
                return Currency.getInstance(attr.s());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == Path.class) {
            if (attr.s() != null) {
                return Path.of(attr.s());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass == byte[].class) {
            if (attr.b() != null) {
                return attr.b().asByteArray();
            }
            throw typeMismatch(path, attr, rawClass);
        }
        if (rawClass.isEnum()) {
            if (attr.s() != null) {
                return Enum.valueOf((Class<Enum>) rawClass, attr.s());
            }
            throw typeMismatch(path, attr, rawClass);
        }
        throw typeMismatch(path, attr, rawClass);
    }

    private static List<Object> convertList(AttributeValue attr, Type targetType, String path) {
        Type elementType = singleTypeArgument(targetType).orElse(Object.class);
        Class<?> rawElement = rawClassOf(elementType);
        List<AttributeValue> elements = extractElements(attr, path, List.class);
        List<Object> converted = new ArrayList<>(elements.size());
        for (int i = 0; i < elements.size(); i++) {
            AttributeValue item = elements.get(i);
            String elementPath = path + "[" + i + "]";
            if (rawElement == AttributeValue.class) {
                converted.add(item);
            } else if (Boolean.TRUE.equals(item.nul())) {
                if (rawElement == Optional.class) {
                    converted.add(Optional.empty());
                } else {
                    throw new IllegalArgumentException(
                        "DynamoDB query list element at '" + elementPath + "' must not be null for non-Optional target "
                            + rawElement.getName());
                }
            } else {
                converted.add(convertValue(item, elementType, elementPath));
            }
        }
        return Collections.unmodifiableList(converted);
    }

    private static Set<Object> convertSet(AttributeValue attr, Type targetType, String path) {
        Type elementType = singleTypeArgument(targetType).orElse(Object.class);
        Class<?> rawElement = rawClassOf(elementType);
        List<AttributeValue> elements = extractElements(attr, path, Set.class);
        Set<Object> converted = new LinkedHashSet<>(elements.size());
        for (int i = 0; i < elements.size(); i++) {
            AttributeValue item = elements.get(i);
            String elementPath = path + "[" + i + "]";
            if (rawElement == AttributeValue.class) {
                converted.add(item);
            } else if (Boolean.TRUE.equals(item.nul())) {
                if (rawElement == Optional.class) {
                    converted.add(Optional.empty());
                } else {
                    throw new IllegalArgumentException(
                        "DynamoDB query set element at '" + elementPath + "' must not be null for non-Optional target "
                            + rawElement.getName());
                }
            } else {
                converted.add(convertValue(item, elementType, elementPath));
            }
        }
        return Collections.unmodifiableSet(converted);
    }

    private static List<AttributeValue> extractElements(AttributeValue attr, String path, Class<?> expected) {
        if (attr.hasL()) {
            return attr.l();
        }
        if (attr.hasSs()) {
            return attr.ss().stream().map(AttributeValue::fromS).toList();
        }
        if (attr.hasNs()) {
            return attr.ns().stream().map(AttributeValue::fromN).toList();
        }
        if (attr.hasBs()) {
            return attr.bs().stream().map(AttributeValue::fromB).toList();
        }
        throw typeMismatch(path, attr, expected);
    }

    private static Map<String, Object> convertMap(AttributeValue attr, Type targetType, String path) {
        if (!attr.hasM()) {
            throw typeMismatch(path, attr, Map.class);
        }
        Type valueType = Object.class;
        if (targetType instanceof ParameterizedType pt && pt.getActualTypeArguments().length == 2) {
            validateMapKeyType(pt.getActualTypeArguments()[0], path);
            valueType = pt.getActualTypeArguments()[1];
        }
        Class<?> rawValue = rawClassOf(valueType);
        Map<String, Object> out = new LinkedHashMap<>(attr.m().size());
        for (Map.Entry<String, AttributeValue> entry : attr.m().entrySet()) {
            AttributeValue val = entry.getValue();
            String entryPath = path + "." + entry.getKey();
            if (rawValue == AttributeValue.class) {
                out.put(entry.getKey(), val);
            } else if (Boolean.TRUE.equals(val.nul())) {
                if (rawValue == Optional.class) {
                    out.put(entry.getKey(), Optional.empty());
                } else {
                    throw new IllegalArgumentException(
                        "DynamoDB query map value at '" + entryPath + "' must not be null for non-Optional target "
                            + rawValue.getName());
                }
            } else {
                out.put(entry.getKey(), convertValue(val, valueType, entryPath));
            }
        }
        return Collections.unmodifiableMap(out);
    }

    private static void validateMapKeyType(Type keyType, String path) {
        if (keyType instanceof WildcardType wildcard) {
            for (Type upper : wildcard.getUpperBounds()) {
                if (!isStringCompatibleBound(upper)) {
                    throw new IllegalArgumentException(
                        "DynamoDB query Map projection at '" + path + "' requires String-compatible keys (found "
                            + keyType.getTypeName() + ")");
                }
            }
            for (Type lower : wildcard.getLowerBounds()) {
                if (!isStringCompatibleBound(lower)) {
                    throw new IllegalArgumentException(
                        "DynamoDB query Map projection at '" + path + "' requires String-compatible keys (found "
                            + keyType.getTypeName() + ")");
                }
            }
            return;
        }
        if (keyType instanceof TypeVariable<?> tv) {
            for (Type bound : tv.getBounds()) {
                if (!isStringCompatibleBound(bound)) {
                    throw new IllegalArgumentException(
                        "DynamoDB query Map projection at '" + path + "' requires String-compatible keys (found "
                            + keyType.getTypeName() + ")");
                }
            }
            return;
        }
        if (!isStringCompatibleBound(keyType)) {
            throw new IllegalArgumentException(
                "DynamoDB query Map projection at '" + path + "' requires String-compatible keys (found "
                    + keyType.getTypeName() + ")");
        }
    }

    private static boolean isStringCompatibleBound(Type type) {
        if (type instanceof Class<?> clazz) {
            return clazz.isAssignableFrom(String.class);
        }
        if (type instanceof ParameterizedType pt && pt.getRawType() instanceof Class<?> raw) {
            return raw.isAssignableFrom(String.class);
        }
        return false;
    }

    private static Object toPlainObject(AttributeValue attr) {
        if (Boolean.TRUE.equals(attr.nul())) {
            return Optional.empty();
        }
        if (attr.s() != null) {
            return attr.s();
        }
        if (attr.n() != null) {
            return new BigDecimal(attr.n());
        }
        if (attr.bool() != null) {
            return attr.bool();
        }
        if (attr.b() != null) {
            return attr.b().asByteArray();
        }
        if (attr.hasL()) {
            List<Object> list = new ArrayList<>(attr.l().size());
            for (AttributeValue el : attr.l()) {
                list.add(toPlainObject(el));
            }
            return Collections.unmodifiableList(list);
        }
        if (attr.hasM()) {
            Map<String, Object> map = new LinkedHashMap<>(attr.m().size());
            for (Map.Entry<String, AttributeValue> e : attr.m().entrySet()) {
                map.put(e.getKey(), toPlainObject(e.getValue()));
            }
            return Collections.unmodifiableMap(map);
        }
        if (attr.hasSs()) {
            return List.copyOf(attr.ss());
        }
        if (attr.hasNs()) {
            return attr.ns().stream().map(BigDecimal::new).toList();
        }
        if (attr.hasBs()) {
            return attr.bs().stream().map(SdkBytes::asByteArray).toList();
        }
        return attr;
    }

    private static String requireNumberString(AttributeValue attr, String path, Class<?> expected) {
        if (attr.n() == null) {
            throw typeMismatch(path, attr, expected);
        }
        return attr.n();
    }

    private static double toFiniteDouble(AttributeValue attr, String path, Class<?> expected) {
        String numStr = requireNumberString(attr, path, expected);
        BigDecimal bd = new BigDecimal(numStr);
        double parsed = bd.doubleValue();
        if (!Double.isFinite(parsed) || (bd.signum() != 0 && parsed == 0.0d)) {
            throw new IllegalArgumentException(
                "DynamoDB numeric attribute '" + numStr + "' at '" + path + "' is outside usable Double range");
        }
        return parsed;
    }

    private static float toFiniteFloat(AttributeValue attr, String path, Class<?> expected) {
        String numStr = requireNumberString(attr, path, expected);
        BigDecimal bd = new BigDecimal(numStr);
        float parsed = bd.floatValue();
        if (!Float.isFinite(parsed) || (bd.signum() != 0 && parsed == 0.0f)) {
            throw new IllegalArgumentException(
                "DynamoDB numeric attribute '" + numStr + "' at '" + path + "' is outside usable Float range");
        }
        return parsed;
    }

    private static Type resolveWildcardTarget(Type type, String path) {
        if (type instanceof WildcardType wt) {
            if (wt.getLowerBounds().length > 0) {
                throw new IllegalArgumentException(
                    "DynamoDB query projection at '" + path + "' does not support lower-bounded wildcard '"
                        + wt.getTypeName() + "'");
            }
            if (wt.getUpperBounds().length == 1) {
                return wt.getUpperBounds()[0];
            }
        }
        return type;
    }

    private static BigDecimal toBigDecimal(AttributeValue attr, String path, Class<?> expected) {
        return new BigDecimal(requireNumberString(attr, path, expected));
    }

    private static Optional<Type> singleTypeArgument(Type type) {
        if (type instanceof ParameterizedType pt && pt.getActualTypeArguments().length == 1) {
            return Optional.of(pt.getActualTypeArguments()[0]);
        }
        return Optional.empty();
    }

    private static Class<?> rawClassOf(Type type) {
        if (type instanceof Class<?> clazz) {
            return clazz;
        }
        if (type instanceof ParameterizedType pt && pt.getRawType() instanceof Class<?> raw) {
            return raw;
        }
        if (type instanceof WildcardType wt && wt.getLowerBounds().length == 0 && wt.getUpperBounds().length == 1) {
            return rawClassOf(wt.getUpperBounds()[0]);
        }
        return Object.class;
    }

    private static IllegalArgumentException typeMismatch(String path, AttributeValue actual, Class<?> expected) {
        return new IllegalArgumentException(
            "DynamoDB query projection field '" + path + "' has incompatible type " + actual.type()
                + " for target " + expected.getName());
    }
}
