package org.pipelineframework.connector.asyncapi.aws;

import java.io.ByteArrayInputStream;
import java.io.IOException;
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
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

import org.pipelineframework.config.pipeline.PipelineJson;
import tools.jackson.databind.JsonNode;

/**
 * Cryptographic verifier and envelope classifier for AWS SNS HTTPS push webhooks.
 *
 * <p>Pins {@code SigningCertURL} strictly to official {@code https://sns.<region>.amazonaws.com/...pem}
 * endpoints (blocking SSRF, redirects, userinfo, query parameters, path traversal, and non-HTTPS URLs),
 * verifies RSA signatures ({@code SignatureVersion} 1 = SHA1withRSA, 2 = SHA256withRSA) against the exact
 * AWS SNS canonical string-to-sign, and separates {@code SubscriptionConfirmation} /
 * {@code UnsubscribeConfirmation} lifecycle messages from {@code Notification} event payloads so subscription
 * handshakes never trigger pipeline executions.</p>
 */
public final class AwsSnsWebhookVerifier {
    private static final Pattern SNS_HOST = Pattern.compile("^sns\\.[a-z0-9-]+\\.amazonaws\\.com$");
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

    /** Verifies the raw AWS SNS JSON webhook body and returns its typed envelope. */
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
        String messageId = requireField(root, "MessageId");
        String topicArn = requireField(root, "TopicArn");
        String message = requireField(root, "Message");
        String timestamp = requireField(root, "Timestamp");
        String signatureVersion = requireField(root, "SignatureVersion");
        String signatureB64 = requireField(root, "Signature");
        URI signingCertUrl = validateSnsCertUrl(requireField(root, "SigningCertURL"));

        String algorithm = switch (signatureVersion) {
            case "1" -> "SHA1withRSA";
            case "2" -> "SHA256withRSA";
            default -> throw new IllegalArgumentException("Unsupported SNS SignatureVersion: " + signatureVersion);
        };

        String stringToSign = buildStringToSign(type, root);
        X509Certificate certificate = loadCertificate(signingCertUrl);
        verifySignature(certificate, algorithm, stringToSign, signatureB64);

        return switch (type) {
            case "Notification" -> {
                Optional<String> subject = optionalField(root, "Subject");
                Map<String, String> attributes = extractMessageAttributes(root.path("MessageAttributes"));
                yield new SnsWebhookEnvelope.Notification(
                    topicArn, messageId, subject, message, timestamp, Map.copyOf(attributes));
            }
            case "SubscriptionConfirmation" -> new SnsWebhookEnvelope.SubscriptionConfirmation(
                topicArn,
                requireField(root, "Token"),
                validateSnsHostUrl(requireField(root, "SubscribeURL"), "SubscribeURL"),
                messageId,
                timestamp);
            case "UnsubscribeConfirmation" -> new SnsWebhookEnvelope.UnsubscribeConfirmation(
                topicArn,
                requireField(root, "Token"),
                validateSnsHostUrl(requireField(root, "SubscribeURL"), "SubscribeURL"),
                messageId,
                timestamp);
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
                appendField(sb, "Message", requireField(root, "Message"));
                appendField(sb, "MessageId", requireField(root, "MessageId"));
                optionalField(root, "Subject").ifPresent(subject -> appendField(sb, "Subject", subject));
                appendField(sb, "Timestamp", requireField(root, "Timestamp"));
                appendField(sb, "TopicArn", requireField(root, "TopicArn"));
                appendField(sb, "Type", type);
            }
            case "SubscriptionConfirmation", "UnsubscribeConfirmation" -> {
                appendField(sb, "Message", requireField(root, "Message"));
                appendField(sb, "MessageId", requireField(root, "MessageId"));
                appendField(sb, "SubscribeURL", requireField(root, "SubscribeURL"));
                appendField(sb, "Timestamp", requireField(root, "Timestamp"));
                appendField(sb, "Token", requireField(root, "Token"));
                appendField(sb, "TopicArn", requireField(root, "TopicArn"));
                appendField(sb, "Type", type);
            }
            default -> throw new IllegalArgumentException("Unsupported SNS message Type: " + type);
        }
        return sb.toString();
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
        try {
            HttpResponse<byte[]> response = client.send(request, HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() != 200) {
                throw new IllegalStateException("SNS certificate endpoint returned HTTP " + response.statusCode());
            }
            byte[] body = response.body();
            if (body == null || body.length == 0 || body.length > MAX_CERT_BYTES) {
                throw new IllegalArgumentException("SNS certificate payload exceeds allowed bounds");
            }
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            return (X509Certificate) factory.generateCertificate(new ByteArrayInputStream(body));
        } catch (IOException | GeneralSecurityException failure) {
            throw new IllegalStateException("Failed to fetch or parse AWS SNS signing certificate", failure);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while fetching AWS SNS signing certificate", interrupted);
        }
    }

    private static Map<String, String> extractMessageAttributes(JsonNode attrsNode) {
        if (attrsNode == null || !attrsNode.isObject()) {
            return Map.of();
        }
        Map<String, String> result = new LinkedHashMap<>();
        attrsNode.properties().forEach(entry -> {
            JsonNode valueNode = entry.getValue().path("Value");
            if (valueNode.isString()) {
                result.put(entry.getKey(), valueNode.textValue());
            }
        });
        return result;
    }

    private static String requireField(JsonNode root, String name) {
        JsonNode node = root.get(name);
        if (node == null || !node.isString() || node.textValue().isBlank()) {
            throw new IllegalArgumentException("SNS webhook missing required string field: " + name);
        }
        return node.textValue();
    }

    private static Optional<String> optionalField(JsonNode root, String name) {
        JsonNode node = root.get(name);
        if (node == null || node.isNull() || !node.isString() || node.textValue().isBlank()) {
            return Optional.empty();
        }
        return Optional.of(node.textValue());
    }

    /** Pluggable X.509 certificate loader for verified AWS SNS certificate URLs. */
    @FunctionalInterface
    public interface CertificateLoader {
        X509Certificate load(URI verifiedCertUrl);
    }

    /** Verified AWS SNS webhook envelope distinguishing lifecycle confirmations from event notifications. */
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
            String timestamp,
            Map<String, String> messageAttributes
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
