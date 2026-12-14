package org.pipelineframework.connector.stripe;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Internal validation, redaction, and canonical digest utilities for the Stripe connector.
 */
final class StripeValues {
    static final String META_COMMAND_ID = "tpf_command_id";
    static final String META_OCCURRENCE_ID = "tpf_occurrence_id";
    static final String META_REQUEST_SHA256 = "tpf_request_sha256";
    static final String META_EXECUTION_ID = "tpf_execution_id";
    static final String META_INTERACTION_ID = "tpf_interaction_id";
    static final String META_CORRELATION_ID = "tpf_correlation_id";
    static final String FORBIDDEN_RESUME_TOKEN_KEY = "tpf_resume_token";

    private static final Pattern SECRET_PATTERN = Pattern.compile(
        "(?i)\\b(?:sk_live|sk_test|rk_live|rk_test|whsec)_[A-Za-z0-9._-]{6,}"
            + "|\\bBearer\\s+[A-Za-z0-9._~+/=-]{8,}"
            + "|(?i)(?:api[_-]?key|secret|signing[_-]?secret|authorization)\\s*[:=]\\s*[^\\s,;\"']+");

    private StripeValues() {
    }

    static String requireNonBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        String trimmed = value.trim();
        rejectControlChars(trimmed, field);
        return trimmed;
    }

    static String optionalText(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        rejectControlChars(trimmed, "value");
        return trimmed;
    }

    static String optionalFreeText(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        rejectUnsafeControlChars(trimmed, "description");
        return trimmed;
    }

    static String optionalCurrency(String value) {
        String normalized = optionalText(value);
        return normalized == null ? null : normalized.toLowerCase(Locale.ROOT);
    }

    static List<StripeMetadataEntry> immutableMetadata(List<StripeMetadataEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            return List.of();
        }
        for (StripeMetadataEntry entry : entries) {
            if (entry == null) {
                throw new IllegalArgumentException("metadata entries must not contain null");
            }
            if (FORBIDDEN_RESUME_TOKEN_KEY.equalsIgnoreCase(entry.key())) {
                throw new IllegalArgumentException(
                    "Stripe metadata must never carry tpf_resume_token; keep resume tokens host-side");
            }
        }
        return List.copyOf(entries);
    }

    static void rejectControlChars(String value, String field) {
        if (value != null && value.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException(field + " must not contain control characters");
        }
    }

    static void rejectUnsafeControlChars(String value, String field) {
        if (value != null && value.codePoints().anyMatch(
            cp -> Character.isISOControl(cp) && cp != '\n' && cp != '\r' && cp != '\t')) {
            throw new IllegalArgumentException(field + " must not contain unsafe control characters");
        }
    }

    static String scrubSecrets(String raw) {
        if (raw == null || raw.isBlank()) {
            return "";
        }
        String scrubbed = SECRET_PATTERN.matcher(raw).replaceAll("[REDACTED]");
        return scrubbed.length() > 512 ? scrubbed.substring(0, 509) + "..." : scrubbed;
    }

    static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    static String keyModeFromApiKey(String apiKey) {
        if (apiKey == null) {
            return "unknown";
        }
        if (apiKey.startsWith("sk_live_") || apiKey.startsWith("rk_live_")) {
            return "live";
        }
        if (apiKey.startsWith("sk_test_") || apiKey.startsWith("rk_test_")) {
            return "test";
        }
        return "custom";
    }
}
