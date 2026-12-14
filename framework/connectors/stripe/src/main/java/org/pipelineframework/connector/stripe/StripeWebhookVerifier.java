package org.pipelineframework.connector.stripe;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Constant-time {@code Stripe-Signature} HMAC-SHA256 webhook verifier with replay timestamp tolerance
 * and multi-{@code v1} rotation support.
 */
public final class StripeWebhookVerifier {
    public static final Duration DEFAULT_TOLERANCE = Duration.ofSeconds(300);
    private static final int MAX_HEADER_LENGTH = 2048;
    private static final int MAX_V1_SIGNATURES = 8;
    private static final String HMAC_SHA256 = "HmacSHA256";
    private static final HexFormat HEX = HexFormat.of();

    private final Duration tolerance;
    private final Clock clock;

    public StripeWebhookVerifier() {
        this(DEFAULT_TOLERANCE, Clock.systemUTC());
    }

    public StripeWebhookVerifier(Duration tolerance) {
        this(tolerance, Clock.systemUTC());
    }

    public StripeWebhookVerifier(Duration tolerance, Clock clock) {
        Objects.requireNonNull(tolerance, "tolerance must not be null");
        if (tolerance.isNegative() || tolerance.isZero()) {
            throw new IllegalArgumentException("webhook replay tolerance must be positive");
        }
        this.tolerance = tolerance;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    /**
     * Verifies the raw webhook payload bytes against the {@code Stripe-Signature} header and signing secret.
     *
     * @return the verified header timestamp as an {@link Instant}
     * @throws StripeWebhookVerificationException when header format, timestamp window, or HMAC fails
     */
    public Instant verify(byte[] rawPayload, String stripeSignatureHeader, StripeSecretValue signingSecret) {
        if (rawPayload == null || rawPayload.length == 0) {
            throw new StripeWebhookVerificationException("empty-payload", "Webhook payload must not be empty");
        }
        if (stripeSignatureHeader == null || stripeSignatureHeader.isBlank()) {
            throw new StripeWebhookVerificationException("missing-signature", "Stripe-Signature header is required");
        }
        if (stripeSignatureHeader.length() > MAX_HEADER_LENGTH) {
            throw new StripeWebhookVerificationException(
                "malformed-signature", "Stripe-Signature header exceeds maximum allowed length");
        }
        Objects.requireNonNull(signingSecret, "signingSecret must not be null");

        ParsedSignature parsed = parseHeader(stripeSignatureHeader);
        Instant now = clock.instant();
        long nowSeconds = now.getEpochSecond();
        long headerSeconds = parsed.timestampSeconds();
        long skewSeconds = nowSeconds >= headerSeconds ? (nowSeconds - headerSeconds) : (headerSeconds - nowSeconds);
        if (skewSeconds > tolerance.toSeconds()) {
            throw new StripeWebhookVerificationException(
                "timestamp-outside-tolerance",
                "Stripe webhook timestamp is outside the configured replay tolerance");
        }
        Instant headerTime = Instant.ofEpochSecond(headerSeconds);

        byte[] expectedMac = computeHmacSha256(parsed.timestampToken(), rawPayload, signingSecret.reveal());
        boolean matched = false;
        for (byte[] candidate : parsed.v1Signatures()) {
            if (MessageDigest.isEqual(expectedMac, candidate)) {
                matched = true;
            }
        }
        if (!matched) {
            throw new StripeWebhookVerificationException(
                "invalid-signature",
                "Stripe-Signature verification failed");
        }
        return headerTime;
    }

    /**
     * Convenience overload accepting UTF-8 text payload and one or more candidate signing secrets
     * (for zero-downtime secret rotation).
     */
    public Instant verifyAny(byte[] rawPayload, String stripeSignatureHeader, List<StripeSecretValue> signingSecrets) {
        if (signingSecrets == null || signingSecrets.isEmpty()) {
            throw new StripeWebhookVerificationException(
                "missing-signing-secret", "At least one webhook signing secret is required");
        }
        StripeWebhookVerificationException lastFailure = null;
        for (StripeSecretValue secret : signingSecrets) {
            try {
                return verify(rawPayload, stripeSignatureHeader, secret);
            } catch (StripeWebhookVerificationException failure) {
                lastFailure = failure;
                if (!"invalid-signature".equals(failure.reasonCode())) {
                    throw failure;
                }
            }
        }
        throw lastFailure;
    }

    /** Computes a valid {@code Stripe-Signature} header value (useful for deterministic test fixtures). */
    public static String signHeader(long timestampSeconds, byte[] rawPayload, StripeSecretValue signingSecret) {
        Objects.requireNonNull(rawPayload, "rawPayload must not be null");
        Objects.requireNonNull(signingSecret, "signingSecret must not be null");
        String timestampToken = Long.toString(timestampSeconds);
        byte[] mac = computeHmacSha256(timestampToken, rawPayload, signingSecret.reveal());
        return "t=" + timestampToken + ",v1=" + HEX.formatHex(mac);
    }

    private static ParsedSignature parseHeader(String header) {
        String timestampToken = null;
        long timestampSeconds = -1L;
        List<byte[]> v1Signatures = new ArrayList<>();
        String[] parts = header.split(",");
        for (String rawPart : parts) {
            String part = rawPart.trim();
            if (part.isEmpty()) {
                continue;
            }
            int eq = part.indexOf('=');
            if (eq <= 0 || eq == part.length() - 1) {
                throw new StripeWebhookVerificationException("malformed-signature", "Malformed Stripe-Signature header");
            }
            String key = part.substring(0, eq).trim();
            String value = part.substring(eq + 1).trim();
            if ("t".equals(key)) {
                if (timestampToken != null) {
                    throw new StripeWebhookVerificationException(
                        "duplicate-timestamp", "Duplicate timestamp in Stripe-Signature header");
                }
                try {
                    timestampSeconds = Long.parseLong(value);
                    if (timestampSeconds <= 0) {
                        throw new NumberFormatException("non-positive timestamp");
                    }
                    timestampToken = value;
                } catch (NumberFormatException invalid) {
                    throw new StripeWebhookVerificationException(
                        "invalid-timestamp", "Invalid timestamp in Stripe-Signature header");
                }
            } else if ("v1".equals(key)) {
                if (v1Signatures.size() >= MAX_V1_SIGNATURES) {
                    throw new StripeWebhookVerificationException(
                        "too-many-signatures", "Stripe-Signature header contains too many v1 signatures");
                }
                if (value.length() != 64) {
                    continue;
                }
                try {
                    v1Signatures.add(HEX.parseHex(value));
                } catch (IllegalArgumentException ignored) {
                    // Ignore malformed v1 candidate; fail closed if no valid v1 matches.
                }
            }
        }
        if (timestampToken == null) {
            throw new StripeWebhookVerificationException(
                "missing-timestamp", "Stripe-Signature header does not include timestamp t");
        }
        if (v1Signatures.isEmpty()) {
            throw new StripeWebhookVerificationException(
                "missing-v1-signature", "Stripe-Signature header does not include a valid v1 signature");
        }
        return new ParsedSignature(timestampToken, timestampSeconds, List.copyOf(v1Signatures));
    }

    private static byte[] computeHmacSha256(String timestampToken, byte[] rawPayload, String secret) {
        try {
            Mac mac = Mac.getInstance(HMAC_SHA256);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_SHA256));
            mac.update(timestampToken.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) '.');
            mac.update(rawPayload);
            return mac.doFinal();
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("HMAC-SHA256 unavailable", failure);
        }
    }

    private record ParsedSignature(String timestampToken, long timestampSeconds, List<byte[]> v1Signatures) {
    }
}
