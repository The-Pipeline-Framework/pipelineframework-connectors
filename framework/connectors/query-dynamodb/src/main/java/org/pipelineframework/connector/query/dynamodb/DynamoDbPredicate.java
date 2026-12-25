package org.pipelineframework.connector.query.dynamodb;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Bounded, injection-safe predicate for DynamoDB Query operations (ADR-0105).
 *
 * <p>Preserves ADR-0016 separation between attribute presence ({@code exists}) and explicit
 * DynamoDB {@code NUL} values ({@code isNull}).</p>
 */
public record DynamoDbPredicate(String operator, List<Object> values) {
    private static final Set<String> SUPPORTED_OPERATORS = Set.of(
        "eq", "ne", "lt", "lte", "gt", "gte", "between", "in", "beginsWith", "contains", "exists", "isNull");

    static final Set<String> SORT_KEY_OPERATORS = Set.of(
        "eq", "lt", "lte", "gt", "gte", "between", "beginsWith");

    public DynamoDbPredicate {
        if (operator == null || operator.isBlank()) {
            throw new IllegalArgumentException("DynamoDB predicate operator must not be blank");
        }
        operator = operator.trim();
        if (!SUPPORTED_OPERATORS.contains(operator)) {
            throw new IllegalArgumentException("DynamoDB predicate operator is not supported: " + operator);
        }
        values = normalizeValues(operator, values);
    }

    private static List<Object> normalizeValues(String operator, List<Object> rawValues) {
        List<Object> normalized = rawValues == null ? List.of() : new ArrayList<>(rawValues);
        return switch (operator) {
            case "exists", "isNull" -> normalizeBoolean(operator, normalized);
            case "between" -> {
                if (normalized.size() != 2) {
                    throw new IllegalArgumentException("DynamoDB predicate between requires exactly two values");
                }
                yield normalizeNonBlankValues(normalized, operator);
            }
            case "in" -> {
                if (normalized.isEmpty()) {
                    throw new IllegalArgumentException("DynamoDB predicate in requires at least one value");
                }
                yield normalizeNonBlankValues(normalized, operator);
            }
            default -> {
                if (normalized.size() != 1) {
                    throw new IllegalArgumentException(
                        "DynamoDB predicate " + operator + " requires exactly one value");
                }
                yield normalizeNonBlankValues(normalized, operator);
            }
        };
    }

    private static List<Object> normalizeBoolean(String operator, List<Object> values) {
        if (values.size() != 1) {
            throw new IllegalArgumentException(
                "DynamoDB predicate " + operator + " requires exactly one boolean value");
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
                    "DynamoDB predicate " + operator + " requires a boolean value");
            };
        }
        throw new IllegalArgumentException("DynamoDB predicate " + operator + " requires a boolean value");
    }

    private static List<Object> normalizeNonBlankValues(List<Object> values, String operator) {
        List<Object> normalized = new ArrayList<>(values.size());
        for (Object value : values) {
            if (value == null) {
                throw new IllegalArgumentException("DynamoDB predicate " + operator + " values must not be null");
            }
            if (value instanceof String text) {
                if (text.isBlank()) {
                    throw new IllegalArgumentException(
                        "DynamoDB predicate " + operator + " values must not be blank");
                }
                normalized.add(text);
            } else {
                normalized.add(value);
            }
        }
        return List.copyOf(normalized);
    }
}
