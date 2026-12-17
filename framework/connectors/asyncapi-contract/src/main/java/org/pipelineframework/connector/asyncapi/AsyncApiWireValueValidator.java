package org.pipelineframework.connector.asyncapi;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;

import tools.jackson.databind.JsonNode;

/** Validates runtime values against the bounded JSON Schema subset retained in an AsyncAPI pin. */
public final class AsyncApiWireValueValidator {
    private static final int MAX_DEPTH = 64;

    private AsyncApiWireValueValidator() {
    }

    public static void validate(JsonNode value, AsyncApiWireSchema schema) {
        validate(value, schema.node(), schema, "$", 0);
    }

    private static void validate(JsonNode value, JsonNode schema, AsyncApiWireSchema owner, String path, int depth) {
        if (depth > MAX_DEPTH) throw new IllegalArgumentException("AsyncAPI wire value exceeds schema depth at " + path);
        if (schema.isBoolean()) {
            if (!schema.booleanValue()) throw new IllegalArgumentException("AsyncAPI wire value is rejected at " + path);
            return;
        }
        alternatives(value, schema, owner, path, depth);
        if (schema.has("const") && !jsonEquals(schema.get("const"), value)) {
            throw new IllegalArgumentException("AsyncAPI wire value disagrees with const at " + path);
        }
        if (schema.path("enum").isArray()) {
            boolean allowed = false;
            for (JsonNode candidate : schema.path("enum")) allowed |= jsonEquals(candidate, value);
            if (!allowed) throw new IllegalArgumentException("AsyncAPI wire value is outside enum at " + path);
        }
        if (!matchesType(value, schema.path("type"))) {
            throw new IllegalArgumentException("AsyncAPI wire value has the wrong type at " + path);
        }
        if (value.isObject()) object(value, schema, owner, path, depth);
        if (value.isArray()) array(value, schema, owner, path, depth);
        if (value.isString()) string(value, schema, owner, path);
        if (value.isNumber()) number(value, schema, path);
    }

    private static void alternatives(
        JsonNode value,
        JsonNode schema,
        AsyncApiWireSchema owner,
        String path,
        int depth
    ) {
        if (schema.path("allOf").isArray()) {
            for (JsonNode item : schema.path("allOf")) validate(value, item, owner, path, depth + 1);
        }
        if (schema.path("anyOf").isArray() && matches(value, schema.path("anyOf"), owner, path, depth) < 1) {
            throw new IllegalArgumentException("AsyncAPI wire value matches no anyOf branch at " + path);
        }
        if (schema.path("oneOf").isArray() && matches(value, schema.path("oneOf"), owner, path, depth) != 1) {
            throw new IllegalArgumentException("AsyncAPI wire value must match exactly one oneOf branch at " + path);
        }
    }

    private static int matches(
        JsonNode value,
        JsonNode alternatives,
        AsyncApiWireSchema owner,
        String path,
        int depth
    ) {
        int matches = 0;
        for (JsonNode candidate : alternatives) {
            try {
                validate(value, candidate, owner, path, depth + 1);
                matches++;
            } catch (IllegalArgumentException ignored) {
                // Expected while evaluating bounded union branches.
            }
        }
        return matches;
    }

    private static boolean matchesType(JsonNode value, JsonNode type) {
        if (type.isMissingNode()) return true;
        if (type.isArray()) {
            for (JsonNode candidate : type) {
                if (candidate.isString() && matchesType(value, candidate.textValue())) return true;
            }
            return false;
        }
        return type.isString() && matchesType(value, type.textValue());
    }

    private static boolean matchesType(JsonNode value, String type) {
        return switch (type) {
            case "null" -> value.isNull();
            case "boolean" -> value.isBoolean();
            case "integer" -> value.isIntegralNumber()
                || (value.isNumber() && isMathematicalInteger(value.decimalValue()));
            case "number" -> value.isNumber();
            case "string" -> value.isString();
            case "array" -> value.isArray();
            case "object" -> value.isObject();
            default -> false;
        };
    }

    private static boolean isMathematicalInteger(BigDecimal value) {
        return value.stripTrailingZeros().scale() <= 0;
    }

    private static boolean jsonEquals(JsonNode left, JsonNode right) {
        if (left == right) return true;
        if (left == null || right == null) return false;
        if (left.isNumber() && right.isNumber()) {
            return left.decimalValue().compareTo(right.decimalValue()) == 0;
        }
        if (left.isObject() && right.isObject()) {
            if (left.size() != right.size()) return false;
            for (Map.Entry<String, JsonNode> entry : left.properties()) {
                if (!right.has(entry.getKey()) || !jsonEquals(entry.getValue(), right.get(entry.getKey()))) {
                    return false;
                }
            }
            return true;
        }
        if (left.isArray() && right.isArray()) {
            if (left.size() != right.size()) return false;
            for (int index = 0; index < left.size(); index++) {
                if (!jsonEquals(left.get(index), right.get(index))) return false;
            }
            return true;
        }
        return left.equals(right);
    }

    private static void object(JsonNode value, JsonNode schema, AsyncApiWireSchema owner, String path, int depth) {
        JsonNode required = schema.path("required");
        if (required.isArray()) {
            required.forEach(field -> {
                if (!field.isString() || !value.has(field.textValue())) {
                    throw new IllegalArgumentException("AsyncAPI wire value is missing required field at "
                        + path + "." + field.asString(""));
                }
            });
        }
        JsonNode properties = schema.path("properties");
        List<Map.Entry<String, JsonNode>> fields = new ArrayList<>();
        value.properties().forEach(fields::add);
        for (Map.Entry<String, JsonNode> field : fields) {
            if (properties.isObject() && properties.has(field.getKey())) {
                validate(field.getValue(), properties.get(field.getKey()), owner,
                    path + "." + field.getKey(), depth + 1);
            } else if (schema.path("additionalProperties").isBoolean()
                && !schema.path("additionalProperties").booleanValue()) {
                throw new IllegalArgumentException("AsyncAPI wire value has an undeclared field at "
                    + path + "." + field.getKey());
            } else if (schema.path("additionalProperties").isObject()) {
                validate(field.getValue(), schema.path("additionalProperties"), owner,
                    path + "." + field.getKey(), depth + 1);
            }
        }
    }

    private static void array(JsonNode value, JsonNode schema, AsyncApiWireSchema owner, String path, int depth) {
        int size = value.size();
        if (schema.path("minItems").canConvertToInt() && size < schema.path("minItems").intValue()) {
            throw new IllegalArgumentException("AsyncAPI wire array is shorter than minItems at " + path);
        }
        if (schema.path("maxItems").canConvertToInt() && size > schema.path("maxItems").intValue()) {
            throw new IllegalArgumentException("AsyncAPI wire array exceeds maxItems at " + path);
        }
        JsonNode items = schema.path("items");
        if (items.isObject() || items.isBoolean()) {
            for (int index = 0; index < size; index++) {
                validate(value.get(index), items, owner, path + "[" + index + "]", depth + 1);
            }
        }
    }

    private static void string(JsonNode value, JsonNode schema, AsyncApiWireSchema owner, String path) {
        int length = value.textValue().codePointCount(0, value.textValue().length());
        if (schema.path("minLength").canConvertToInt() && length < schema.path("minLength").intValue()) {
            throw new IllegalArgumentException("AsyncAPI wire string is shorter than minLength at " + path);
        }
        if (schema.path("maxLength").canConvertToInt() && length > schema.path("maxLength").intValue()) {
            throw new IllegalArgumentException("AsyncAPI wire string exceeds maxLength at " + path);
        }
        if (schema.path("pattern").isString()) {
            if (!owner.matchesPattern(schema.path("pattern").textValue(), value.textValue())) {
                throw new IllegalArgumentException("AsyncAPI wire string does not match pattern at " + path);
            }
        }
    }

    private static void number(JsonNode value, JsonNode schema, String path) {
        BigDecimal actual = value.decimalValue();
        compare(actual, schema, "minimum", path, comparison -> comparison < 0);
        compare(actual, schema, "exclusiveMinimum", path, comparison -> comparison <= 0);
        compare(actual, schema, "maximum", path, comparison -> comparison > 0);
        compare(actual, schema, "exclusiveMaximum", path, comparison -> comparison >= 0);
    }

    private static void compare(
        BigDecimal actual,
        JsonNode schema,
        String bound,
        String path,
        IntPredicate invalid
    ) {
        if (schema.path(bound).isNumber()
            && invalid.test(actual.compareTo(schema.path(bound).decimalValue()))) {
            throw new IllegalArgumentException("AsyncAPI wire number violates " + bound + " at " + path);
        }
    }
}
