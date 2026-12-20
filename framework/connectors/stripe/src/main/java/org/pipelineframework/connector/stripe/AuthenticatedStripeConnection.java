package org.pipelineframework.connector.stripe;

import java.net.URI;
import java.net.http.HttpClient;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ResolvedConnection;

/**
 * Runtime-only authenticated Stripe connection. Keeps credentials out of connector configuration
 * and redacts secrets in {@link #toString()}.
 */
public final class AuthenticatedStripeConnection implements ResolvedConnection {
    public static final URI DEFAULT_BASE_URI = URI.create("https://api.stripe.com");

    private final HttpClient httpClient;
    private final StripeSecretValue apiKey;
    private final Optional<StripeSecretValue> webhookSigningSecret;
    private final URI baseUri;
    private final Optional<String> stripeVersion;
    private final Optional<String> accountId;

    private AuthenticatedStripeConnection(
        HttpClient httpClient,
        StripeSecretValue apiKey,
        Optional<StripeSecretValue> webhookSigningSecret,
        URI baseUri,
        Optional<String> stripeVersion,
        Optional<String> accountId
    ) {
        HttpClient validatedClient = Objects.requireNonNull(httpClient, "Stripe HttpClient must not be null");
        if (validatedClient.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new IllegalArgumentException("Stripe HttpClient must use Redirect.NEVER");
        }
        this.httpClient = validatedClient;
        this.apiKey = Objects.requireNonNull(apiKey, "Stripe apiKey must not be null");
        this.webhookSigningSecret = Objects.requireNonNull(
            webhookSigningSecret, "Stripe webhookSigningSecret must not be null");
        this.baseUri = normalizeBaseUri(Objects.requireNonNull(baseUri, "Stripe baseUri must not be null"));
        this.stripeVersion = Objects.requireNonNull(stripeVersion, "stripeVersion must not be null")
            .map(value -> StripeValues.requireNonBlank(value, "stripeVersion"));
        this.accountId = Objects.requireNonNull(accountId, "accountId must not be null")
            .map(value -> StripeValues.requireNonBlank(value, "accountId"));
    }

    public static AuthenticatedStripeConnection of(HttpClient httpClient, StripeSecretValue apiKey) {
        return new AuthenticatedStripeConnection(
            httpClient, apiKey, Optional.empty(), DEFAULT_BASE_URI, Optional.empty(), Optional.empty());
    }

    public static AuthenticatedStripeConnection of(
        HttpClient httpClient,
        StripeSecretValue apiKey,
        Optional<StripeSecretValue> webhookSigningSecret,
        URI baseUri,
        Optional<String> stripeVersion,
        Optional<String> accountId
    ) {
        return new AuthenticatedStripeConnection(
            httpClient, apiKey, webhookSigningSecret, baseUri, stripeVersion, accountId);
    }

    public HttpClient httpClient() {
        return httpClient;
    }

    StripeSecretValue apiKey() {
        return apiKey;
    }

    public Optional<StripeSecretValue> webhookSigningSecret() {
        return webhookSigningSecret;
    }

    public URI baseUri() {
        return baseUri;
    }

    public Optional<String> stripeVersion() {
        return stripeVersion;
    }

    /**
     * Optional non-secret own-account identifier ({@code acct_...}) used strictly for
     * {@code CommandRecoveryTarget} destination binding. This connector targets direct merchant
     * accounts (not Stripe Connect) and does not emit the {@code Stripe-Account} header.
     */
    public Optional<String> accountId() {
        return accountId;
    }

    public String keyMode() {
        return apiKey.keyMode();
    }

    /**
     * Derives a non-sensitive opaque destination identity for {@code CommandRecoveryTarget}.
     * Never includes API keys, secrets, credential hashes, or raw URLs. Includes a non-secret
     * path digest when the normalized base URI carries a non-empty path prefix.
     */
    public String recoveryDestinationIdentity(
        ConnectionRef connectionRef,
        Optional<String> configuredAccountId
    ) {
        String effectiveAccount = accountId.or(() -> configuredAccountId).orElse("default");
        String host = baseUri.getHost() == null ? "api.stripe.com" : baseUri.getHost().toLowerCase(Locale.ROOT);
        int port = baseUri.getPort();
        String endpointToken = port > 0 ? host + ":" + port : host;
        String rawPath = baseUri.getRawPath();
        String pathSuffix = (rawPath != null && !rawPath.isEmpty() && !"/".equals(rawPath))
            ? ":p_" + StripeValues.sha256Hex(rawPath).substring(0, 12)
            : "";
        String candidate = "stripe:" + sanitizeToken(effectiveAccount)
            + ":" + sanitizeToken(keyMode())
            + ":" + sanitizeToken(endpointToken)
            + pathSuffix
            + ":" + sanitizeToken(connectionRef.value());
        if (candidate.length() <= 128) {
            return candidate;
        }
        String digest = StripeValues.sha256Hex(candidate).substring(0, 32);
        return candidate.substring(0, 95) + ":" + digest;
    }

    private static URI normalizeBaseUri(URI uri) {
        String scheme = uri.getScheme();
        if (scheme == null || (!"https".equalsIgnoreCase(scheme) && !"http".equalsIgnoreCase(scheme))) {
            throw new IllegalArgumentException("Stripe baseUri must use https or http scheme");
        }
        if (uri.getHost() == null || uri.getHost().isBlank()) {
            throw new IllegalArgumentException("Stripe baseUri must include a host");
        }
        if ("http".equalsIgnoreCase(scheme) && !isLoopbackHost(uri.getHost())) {
            throw new IllegalArgumentException("Stripe baseUri must use https for non-loopback hosts");
        }
        if (uri.getRawUserInfo() != null) {
            throw new IllegalArgumentException("Stripe baseUri must not contain embedded userinfo credentials");
        }
        if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("Stripe baseUri must not contain query or fragment components");
        }
        String text = uri.toString();
        while (text.endsWith("/")) {
            text = text.substring(0, text.length() - 1);
        }
        return URI.create(text);
    }

    private static boolean isLoopbackHost(String host) {
        String normalized = host.toLowerCase(Locale.ROOT);
        if ("localhost".equals(normalized) || "127.0.0.1".equals(normalized) || "::1".equals(normalized) || "[::1]".equals(normalized)) {
            return true;
        }
        String unwrapped = normalized.startsWith("[") && normalized.endsWith("]")
            ? normalized.substring(1, normalized.length() - 1)
            : normalized;
        if (isNumericIpLiteral(unwrapped)) {
            try {
                return java.net.InetAddress.getByName(unwrapped).isLoopbackAddress();
            } catch (java.net.UnknownHostException ignored) {
                return false;
            }
        }
        return false;
    }

    private static boolean isNumericIpLiteral(String host) {
        if (host.isEmpty()) {
            return false;
        }
        boolean hasColon = host.indexOf(':') >= 0;
        if (hasColon) {
            for (int i = 0; i < host.length(); i++) {
                char c = host.charAt(i);
                if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || c == ':' || c == '.')) {
                    return false;
                }
            }
            return true;
        }
        for (int i = 0; i < host.length(); i++) {
            char c = host.charAt(i);
            if (!((c >= '0' && c <= '9') || c == '.')) {
                return false;
            }
        }
        return true;
    }

    private static String sanitizeToken(String raw) {
        String cleaned = raw.replaceAll("[^A-Za-z0-9._:-]", "_");
        return cleaned.isEmpty() ? "unknown" : cleaned;
    }

    @Override
    public String toString() {
        return "AuthenticatedStripeConnection[baseUri=" + baseUri
            + ", keyMode=" + keyMode()
            + ", accountId=" + accountId.orElse("<unset>")
            + ", apiKey=[REDACTED], webhookSigningSecret="
            + (webhookSigningSecret.isPresent() ? "[REDACTED]" : "<unset>") + "]";
    }
}
