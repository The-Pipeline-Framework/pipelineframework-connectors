package org.pipelineframework.connector.asyncapi;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Explicit projection and honesty level of TPF's Command providerIdempotencyKey onto an AsyncAPI message. */
public record AsyncApiIdempotencyKeyPin(
    Location location,
    Optional<String> target,
    Guarantee guarantee,
    Transform transform
) {
    public enum Location {
        HEADER,
        PAYLOAD_POINTER,
        CLOUDEVENTS_ID,
        BROKER_DEDUPLICATION_ID
    }

    public enum Guarantee {
        BROKER_ENFORCED,
        PROVIDER_ENFORCED,
        CONSUMER_PROPAGATED
    }

    public enum Transform {
        RAW,
        SHA256_HEX
    }

    public AsyncApiIdempotencyKeyPin {
        location = Objects.requireNonNull(location, "idempotency key location must not be null");
        target = Objects.requireNonNull(target, "idempotency key target must not be null");
        guarantee = Objects.requireNonNull(guarantee, "idempotency key guarantee must not be null");
        transform = Objects.requireNonNull(transform, "idempotency key transform must not be null");
        switch (location) {
            case HEADER -> {
                String header = target.map(String::trim).filter(v -> !v.isEmpty()).orElseThrow(() ->
                    new IllegalArgumentException("HEADER idempotency key requires a non-blank header name"));
                if (!header.matches("[!#$%&'*+.^_`|~0-9A-Za-z-]{1,256}")) {
                    throw new IllegalArgumentException("invalid idempotency header name: " + header);
                }
                target = Optional.of(header);
            }
            case PAYLOAD_POINTER -> {
                String pointer = target.orElseThrow(() ->
                    new IllegalArgumentException("PAYLOAD_POINTER idempotency key requires a JSON Pointer"));
                target = Optional.of(AsyncApiChannelBindingPin.validateObjectPointer(pointer, "idempotency key pointer"));
            }
            case CLOUDEVENTS_ID, BROKER_DEDUPLICATION_ID -> {
                if (target.isPresent()) {
                    throw new IllegalArgumentException(location + " idempotency key must not declare a target name/pointer");
                }
            }
        }
    }

    public boolean advertisesProviderIdempotency() {
        return guarantee == Guarantee.BROKER_ENFORCED || guarantee == Guarantee.PROVIDER_ENFORCED;
    }

    public void validateFor(String protocol, AsyncApiCloudEventsPin cloudEvents) {
        if (AsyncApiProtocol.EVENTBRIDGE.equals(protocol) && location == Location.HEADER) {
            throw new IllegalArgumentException(
                "EventBridge does not support custom message headers; use CLOUDEVENTS_ID or PAYLOAD_POINTER for providerIdempotencyKey");
        }
        if (location == Location.BROKER_DEDUPLICATION_ID && !AsyncApiProtocol.supportsBrokerDeduplication(protocol)) {
            throw new IllegalArgumentException("BROKER_DEDUPLICATION_ID requires a FIFO broker protocol, got: " + protocol);
        }
        if (location == Location.CLOUDEVENTS_ID && cloudEvents.mode() == AsyncApiCloudEventsPin.Mode.NONE) {
            throw new IllegalArgumentException("CLOUDEVENTS_ID requires CloudEvents BINARY or STRUCTURED mode");
        }
        if (guarantee == Guarantee.BROKER_ENFORCED
            && (!AsyncApiProtocol.supportsBrokerDeduplication(protocol) || location != Location.BROKER_DEDUPLICATION_ID)) {
            throw new IllegalArgumentException(
                "BROKER_ENFORCED guarantee requires sqs-fifo or sns-fifo with BROKER_DEDUPLICATION_ID");
        }
        if (guarantee == Guarantee.PROVIDER_ENFORCED
            && (!AsyncApiProtocol.HTTP.equals(protocol)
                || (location != Location.HEADER && location != Location.CLOUDEVENTS_ID))) {
            throw new IllegalArgumentException(
                "PROVIDER_ENFORCED guarantee requires http protocol with HEADER or CLOUDEVENTS_ID");
        }
    }

    public String projectValue(String rawKey) {
        String key = Objects.requireNonNull(rawKey, "provider idempotency key must not be null").trim();
        if (key.isEmpty()) {
            throw new IllegalArgumentException("provider idempotency key must not be blank");
        }
        if (transform == Transform.SHA256_HEX) {
            try {
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(key.getBytes(StandardCharsets.UTF_8)));
            } catch (NoSuchAlgorithmException impossible) {
                throw new IllegalStateException("SHA-256 is unavailable", impossible);
            }
        }
        return key;
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("location", location.name());
        target.ifPresent(value -> node.put("target", value));
        node.put("guarantee", guarantee.name());
        node.put("transform", transform.name());
        return node;
    }

    public static AsyncApiIdempotencyKeyPin fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI providerIdempotencyKey must be an object");
        }
        return new AsyncApiIdempotencyKeyPin(
            Location.valueOf(node.path("location").asString("")),
            AsyncApiChannelBindingPin.optionalString(node, "target"),
            Guarantee.valueOf(node.path("guarantee").asString("")),
            node.has("transform") ? Transform.valueOf(node.path("transform").asString("")) : Transform.RAW);
    }
}
