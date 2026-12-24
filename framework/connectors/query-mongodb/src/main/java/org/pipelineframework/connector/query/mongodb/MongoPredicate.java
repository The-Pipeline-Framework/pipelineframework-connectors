package org.pipelineframework.connector.query.mongodb;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Bounded, injection-safe predicate for MongoDB Query operations (ADR-0104).
 *
 * <p>Preserves ADR-0016 separation between field presence ({@code exists}) and explicit null
 * values ({@code isNull}) rather than inheriting MongoDB's ambiguous {@code { field: null }}
 * shorthand.</p>
 */
public record MongoPredicate(String operator, List<Object> values) {
    private static final Set<String> SUPPORTED_OPERATORS = Set.of(
        "eq", "ne", "in", "nin", "gt", "gte", "lt", "lte", "between", "prefix", "contains", "exists", "isNull");

    public MongoPredicate {
        if (operator == null || operator.isBlank()) {
            throw new IllegalArgumentException("MongoDB predicate operator must not be blank");
        }
        operator = operator.trim();
        if (!SUPPORTED_OPERATORS.contains(operator)) {
            throw new IllegalArgumentException("MongoDB predicate operator is not supported: " + operator);
        }
        values = normalizeValues(operator, values);
    }

    private static List<Object> normalizeValues(String operator, List<Object> rawValues) {
        List<Object> normalized = rawValues == null ? List.of() : new ArrayList<>(rawValues);
        return switch (operator) {
            case "exists", "isNull" -> normalizeBoolean(operator, normalized);
            case "between" -> {
                if (normalized.size() != 2) {
                    throw new IllegalArgumentException("MongoDB predicate between requires exactly two values");
                }
                yield normalizeNonBlankValues(normalized, operator);
            }
            case "in", "nin" -> {
                if (normalized.isEmpty()) {
                    throw new IllegalArgumentException("MongoDB predicate " + operator + " requires at least one value");
                }
                yield normalizeNonBlankValues(normalized, operator);
            }
            default -> {
                if (normalized.size() != 1) {
                    throw new IllegalArgumentException("MongoDB predicate " + operator + " requires exactly one value");
                }
                yield normalizeNonBlankValues(normalized, operator);
            }
        };
    }

    private static List<Object> normalizeBoolean(String operator, List<Object> values) {
        if (values.size() != 1) {
            throw new IllegalArgumentException("MongoDB predicate " + operator + " requires exactly one boolean value");
        }
        Object value = values.getFirst();
        if (value instanceof Boolean) {
            return List.of(value);
        }
        if (value instanceof String text) {
            return switch (text.trim().toLowerCase(Locale.ROOT)) {
                case "true" -> List.of(Boolean.TRUE);
                case "false" -> List.of(Boolean.FALSE);
                default -> throw new IllegalArgumentException(
                    "MongoDB predicate " + operator + " requires a boolean value");
            };
        }
        throw new IllegalArgumentException("MongoDB predicate " + operator + " requires a boolean value");
    }

    private static List<Object> normalizeNonBlankValues(List<Object> values, String operator) {
        List<Object> normalized = new ArrayList<>(values.size());
        for (Object value : values) {
            if (value == null) {
                throw new IllegalArgumentException("MongoDB predicate " + operator + " values must not be null");
            }
            if (value instanceof String text) {
                if (text.isBlank()) {
                    throw new IllegalArgumentException("MongoDB predicate " + operator + " values must not be blank");
                }
                normalized.add(text.trim());
            } else {
                normalized.add(value);
            }
        }
        return List.copyOf(normalized);
    }
}
