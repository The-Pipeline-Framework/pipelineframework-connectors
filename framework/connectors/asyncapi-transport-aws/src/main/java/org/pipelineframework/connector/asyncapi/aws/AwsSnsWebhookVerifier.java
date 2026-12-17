package org.pipelineframework.connector.asyncapi.aws;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

import org.pipelineframework.config.pipeline.PipelineJson;
import tools.jackson.databind.JsonNode;

/**
 * Cryptographic verifier and envelope classifier for AWS SNS HTTPS push webhooks.
 *
 * <p>Pins {@code SigningCertURL} strictly to official {@code https://sns.<region>.amazonaws.com/...pem}
 * endpoints (blocking SSRF, redirects, userinfo, query parameters, path traversal, and non-HTTPS URLs),
 * validates structured signed fields ({@code MessageId} UUID, {@code Timestamp} ISO-8601, {@code TopicArn}
 * ARN, single-line {@code Token}/{@code Subject}) before canonicalisation to prevent delimiter-shift forgery,
 * verifies RSA signatures ({@code SignatureVersion} 1 = SHA1withRSA, 2 = SHA256withRSA) against the exact
 * AWS SNS canonical string-to-sign, and separates {@code SubscriptionConfirmation} /
 * {@code UnsubscribeConfirmation} lifecycle messages from {@code Notification} event payloads. Unsigned SNS
 * JSON {@code MessageAttributes} are intentionally excluded from the verified envelope.</p>
 */
public final class AwsSnsWebhookVerifier {
    private static final Pattern SNS_HOST = Pattern.compile("^sns\\.[a-z0-9-]+\\.amazonaws\\.com$");
    private static final Pattern UUID_PATTERN = Pattern.compile(
        "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
    private static final Pattern SNS_TOPIC_ARN = Pattern.compile(
        "^arn:aws[a-z-]*:sns:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_.-]+$");
    private static final Pattern SINGLE_LINE_TOKEN = Pattern.compile("^[A-Za-z0-9+/=_-]{1,4096}$");
    private static final int MAX_CERT_BYTES = 65_536;
    private static final int MAX_CACHED_CERTS = 64;
    private static final Duration CERT_TIMEOUT = Duration.ofSeconds(5);

    private final CertificateLoader certificateLoader;
    private final Map<URI, X509Certificate> certCache = new ConcurrentHashMap<>();

    public AwsSnsWebhookVerifier() {
        this(AwsSnsWebhookVerifier::fetchCertificate);
    }

    public AwsSnsWebhookVerifier(CertificateLoader certificateLoader) {
        this.certificateLoader = Objects.requireNonNull(certificateLoader, "certificateLoader must not be null");
    }

    /** Verifies the raw AWS SNS JSON webhook body and returns its cryptographically authenticated envelope. */
    public SnsWebhookEnvelope verify(byte[] rawBody) {
        Objects.requireNonNull(rawBody, "SNS webhook body must not be null");
        JsonNode root;
        try {
            root = Objects.requireNonNull(PipelineJson.mapper().reader()
                .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(rawBody));
        } catch (Exception failure) {
            throw new IllegalArgumentException("SNS webhook body is not valid JSON", failure);
        }
        if (!root.isObject()) {
            throw new IllegalArgumentException("SNS webhook body must be a JSON object");
        }

        String type = requireField(root, "Type");
        String messageId = validateMessageId(requireField(root, "MessageId"));
        String topicArn = validateTopicArn(requireField(root, "TopicArn"));
        String message = requireStringAllowEmpty(root, "Message");
        String timestamp = validateTimestamp(requireField(root, "Timestamp"));
        String signatureVersion = requireField(root, "SignatureVersion");
        String signatureB64 = requireField(root, "Signature");
        URI signingCertUrl = validateSnsCertUrl(requireField(root, "SigningCertURL"));

        String algorithm = switch (signatureVersion) {
            case "1" -> "SHA1withRSA";
            case "2" -> "SHA256withRSA";
            default -> throw new IllegalArgumentException("Unsupported SNS SignatureVersion: " + signatureVersion);
        };

        Optional<String> subject = Optional.empty();
        String token = "";
        URI subscribeUrl = null;
        switch (type) {
            case "Notification" -> subject = optionalSubject(root);
            case "SubscriptionConfirmation", "UnsubscribeConfirmation" -> {
                token = validateToken(requireField(root, "Token"));
                subscribeUrl = validateSnsHostUrl(requireField(root, "SubscribeURL"), "SubscribeURL");
            }
            default -> throw new IllegalArgumentException("Unsupported SNS message Type: " + type);
        }

        String stringToSign = buildStringToSign(type, root);
        X509Certificate certificate = loadCertificate(signingCertUrl);
        verifySignature(certificate, algorithm, stringToSign, signatureB64);

        return switch (type) {
            case "Notification" -> new SnsWebhookEnvelope.Notification(
                topicArn, messageId, subject, message, timestamp);
            case "SubscriptionConfirmation" -> new SnsWebhookEnvelope.SubscriptionConfirmation(
                topicArn, token, Objects.requireNonNull(subscribeUrl), messageId, timestamp);
            case "UnsubscribeConfirmation" -> new SnsWebhookEnvelope.UnsubscribeConfirmation(
                topicArn, token, Objects.requireNonNull(subscribeUrl), messageId, timestamp);
            default -> throw new IllegalArgumentException("Unsupported SNS message Type: " + type);
        };
    }

    /** Validates that a SigningCertURL strictly targets an AWS SNS regional PEM certificate endpoint. */
    public static URI validateSnsCertUrl(String rawUrl) {
        URI uri = validateSnsHostUrl(rawUrl, "SigningCertURL");
        if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("SNS SigningCertURL must not include query or fragment");
        }
        String path = uri.getRawPath();
        if (path == null || !path.startsWith("/") || !path.endsWith(".pem") || path.contains("..")) {
            throw new IllegalArgumentException("SNS SigningCertURL path must be a normalized .pem path");
        }
        return uri;
    }

    private static URI validateSnsHostUrl(String rawUrl, String label) {
        if (rawUrl.indexOf('\n') >= 0 || rawUrl.indexOf('\r') >= 0) {
            throw new IllegalArgumentException("SNS " + label + " must not contain line breaks");
        }
        URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("Invalid SNS " + label, failure);
        }
        if (!"https".equalsIgnoreCase(uri.getScheme())) {
            throw new IllegalArgumentException("SNS " + label + " must use HTTPS");
        }
        if (uri.getRawUserInfo() != null) {
            throw new IllegalArgumentException("SNS " + label + " must not contain userinfo");
        }
        if (uri.getPort() != -1 && uri.getPort() != 443) {
            throw new IllegalArgumentException("SNS " + label + " must use default HTTPS port 443");
        }
        String host = uri.getHost();
        if (host == null || !SNS_HOST.matcher(host.toLowerCase(Locale.ROOT)).matches()) {
            throw new IllegalArgumentException("SNS " + label + " host is not an official AWS SNS endpoint: " + host);
        }
        return uri;
    }

    static String buildStringToSign(String type, JsonNode root) {
        StringBuilder sb = new StringBuilder();
        switch (type) {
            case "Notification" -> {
                appendField(sb, "Message", requireStringAllowEmpty(root, "Message"));
                appendField(sb, "MessageId", validateMessageId(requireField(root, "MessageId")));
                optionalSubject(root).ifPresent(subject -> appendField(sb, "Subject", subject));
                appendField(sb, "Timestamp", validateTimestamp(requireField(root, "Timestamp")));
                appendField(sb, "TopicArn", validateTopicArn(requireField(root, "TopicArn")));
                appendField(sb, "Type", type);
            }
            case "SubscriptionConfirmation", "UnsubscribeConfirmation" -> {
                appendField(sb, "Message", requireStringAllowEmpty(root, "Message"));
                appendField(sb, "MessageId", validateMessageId(requireField(root, "MessageId")));
                appendField(sb, "SubscribeURL",
                    validateSnsHostUrl(requireField(root, "SubscribeURL"), "SubscribeURL").toASCIIString());
                appendField(sb, "Timestamp", validateTimestamp(requireField(root, "Timestamp")));
                appendField(sb, "Token", validateToken(requireField(root, "Token")));
                appendField(sb, "TopicArn", validateTopicArn(requireField(root, "TopicArn")));
                appendField(sb, "Type", type);
            }
            default -> throw new IllegalArgumentException("Unsupported SNS message Type: " + type);
        }
        return sb.toString();
    }

    private static String validateMessageId(String value) {
        if (!UUID_PATTERN.matcher(value).matches()) {
            throw new IllegalArgumentException("SNS MessageId must be a valid UUID");
        }
        return value;
    }

    private static String validateTopicArn(String value) {
        if (!SNS_TOPIC_ARN.matcher(value).matches()) {
            throw new IllegalArgumentException("SNS TopicArn must be a valid AWS SNS topic ARN");
        }
        return value;
    }

    private static String validateTimestamp(String value) {
        if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0) {
            throw new IllegalArgumentException("SNS Timestamp must not contain line breaks");
        }
        try {
            Instant.parse(value);
        } catch (DateTimeParseException failure) {
            throw new IllegalArgumentException("SNS Timestamp must be a valid ISO-8601 instant", failure);
        }
        return value;
    }

    private static String validateToken(String value) {
        if (!SINGLE_LINE_TOKEN.matcher(value).matches()) {
            throw new IllegalArgumentException("SNS Token must be a bounded single-line token");
        }
        return value;
    }

    private static Optional<String> optionalSubject(JsonNode root) {
        JsonNode node = root.get("Subject");
        if (node == null || node.isNull()) {
            return Optional.empty();
        }
        if (!node.isString()) {
            throw new IllegalArgumentException("SNS Subject must be a string when present");
        }
        String value = node.textValue();
        if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0) {
            throw new IllegalArgumentException("SNS Subject must not contain line breaks");
        }
        return Optional.of(value);
    }

    private static void appendField(StringBuilder sb, String name, String value) {
        sb.append(name).append('\n').append(value).append('\n');
    }

    private X509Certificate loadCertificate(URI certUrl) {
        X509Certificate cached = certCache.get(certUrl);
        if (cached != null) {
            return cached;
        }
        X509Certificate loaded = certificateLoader.load(certUrl);
        if (loaded == null) {
            throw new IllegalStateException("SNS certificate loader returned null for " + certUrl);
        }
        if (certCache.size() < MAX_CACHED_CERTS) {
            certCache.putIfAbsent(certUrl, loaded);
        }
        return loaded;
    }

    private static void verifySignature(
        X509Certificate cert,
        String algorithm,
        String stringToSign,
        String signatureB64
    ) {
        byte[] sigBytes;
        try {
            sigBytes = Base64.getDecoder().decode(signatureB64.trim());
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("SNS Signature is not valid Base64", failure);
        }
        try {
            cert.checkValidity();
            Signature verifier = Signature.getInstance(algorithm);
            verifier.initVerify(cert.getPublicKey());
            verifier.update(stringToSign.getBytes(StandardCharsets.UTF_8));
            if (!verifier.verify(sigBytes)) {
                throw new IllegalArgumentException("SNS webhook signature verification failed");
            }
        } catch (GeneralSecurityException failure) {
            throw new IllegalArgumentException("Unable to verify SNS webhook signature", failure);
        }
    }

    private static X509Certificate fetchCertificate(URI certUrl) {
        HttpClient client = HttpClient.newBuilder()
            .followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(CERT_TIMEOUT)
            .build();
        HttpRequest request = HttpRequest.newBuilder(certUrl)
            .timeout(CERT_TIMEOUT)
            .GET()
            .build();
        CompletableFuture<HttpResponse<byte[]>> exchange =
            client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray());
        try {
            HttpResponse<byte[]> response = exchange.get(CERT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (response.statusCode() != 200) {
                throw new IllegalStateException("SNS certificate endpoint returned HTTP " + response.statusCode());
            }
            byte[] body = response.body();
            if (body == null || body.length == 0 || body.length > MAX_CERT_BYTES) {
                throw new IllegalArgumentException("SNS certificate payload exceeds allowed bounds");
            }
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            return (X509Certificate) factory.generateCertificate(new ByteArrayInputStream(body));
        } catch (TimeoutException timeout) {
            exchange.cancel(true);
            throw new IllegalStateException("Timed out fetching AWS SNS signing certificate", timeout);
        } catch (ExecutionException | GeneralSecurityException failure) {
            throw new IllegalStateException("Failed to fetch or parse AWS SNS signing certificate", failure);
        } catch (InterruptedException interrupted) {
            exchange.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while fetching AWS SNS signing certificate", interrupted);
        }
    }

    private static String requireField(JsonNode root, String name) {
        JsonNode node = root.get(name);
        if (node == null || !node.isString() || node.textValue().isBlank()) {
            throw new IllegalArgumentException("SNS webhook missing required string field: " + name);
        }
        return node.textValue();
    }

    private static String requireStringAllowEmpty(JsonNode root, String name) {
        JsonNode node = root.get(name);
        if (node == null || !node.isString()) {
            throw new IllegalArgumentException("SNS webhook missing required string field: " + name);
        }
        return node.textValue();
    }

    /** Pluggable X.509 certificate loader for verified AWS SNS certificate URLs. */
    @FunctionalInterface
    public interface CertificateLoader {
        X509Certificate load(URI verifiedCertUrl);
    }

    /** Verified AWS SNS webhook envelope carrying only cryptographically signed SNS fields. */
    public sealed interface SnsWebhookEnvelope
        permits SnsWebhookEnvelope.Notification,
            SnsWebhookEnvelope.SubscriptionConfirmation,
            SnsWebhookEnvelope.UnsubscribeConfirmation {

        String topicArn();

        String messageId();

        String timestamp();

        record Notification(
            String topicArn,
            String messageId,
            Optional<String> subject,
            String message,
            String timestamp
        ) implements SnsWebhookEnvelope { }

        record SubscriptionConfirmation(
            String topicArn,
            String token,
            URI subscribeUrl,
            String messageId,
            String timestamp
        ) implements SnsWebhookEnvelope { }

        record UnsubscribeConfirmation(
            String topicArn,
            String token,
            URI subscribeUrl,
            String messageId,
            String timestamp
        ) implements SnsWebhookEnvelope { }
    }
}
