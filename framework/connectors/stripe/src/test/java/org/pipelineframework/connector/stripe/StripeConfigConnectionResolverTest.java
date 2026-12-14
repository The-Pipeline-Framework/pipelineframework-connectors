package org.pipelineframework.connector.stripe;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.util.Map;
import java.util.Optional;

import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.smallrye.config.common.MapBackedConfigSource;
import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ConnectionResolutionException;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectorExecutionContext;

class StripeConfigConnectionResolverTest {

    @Test
    void resolvesNamedConnectionFromMicroProfileConfigAndRedactsSecrets() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withSources(new MapBackedConfigSource("app-secrets", Map.of(
                "pipeline.stripe.billing.api-key", "sk_test_51abc1234567890",
                "pipeline.stripe.billing.webhook-signing-secret", "whsec_test_9876543210",
                "pipeline.stripe.billing.api-base", "https://api.stripe.com/",
                "pipeline.stripe.billing.stripe-version", "2025-10-29.clover",
                "pipeline.stripe.billing.account-id", "acct_1TpfCloudTest"
            ), 280) {})
            .build();

        StripeConfigConnectionResolver resolver = new StripeConfigConnectionResolver(
            config, StripeConfigConnectionResolver.defaultHttpClient());

        AuthenticatedStripeConnection connection = resolver.resolve(new ConnectionResolutionRequest<>(
            new ConnectionRef("billing"),
            AuthenticatedStripeConnection.class,
            ConnectorExecutionContext.empty()))
            .toCompletableFuture()
            .join();

        assertEquals(URI.create("https://api.stripe.com"), connection.baseUri());
        assertEquals("test", connection.keyMode());
        assertEquals(Optional.of("2025-10-29.clover"), connection.stripeVersion());
        assertEquals(Optional.of("acct_1TpfCloudTest"), connection.accountId());
        assertTrue(connection.webhookSigningSecret().isPresent());

        // Zero secret leakage in toString() and recovery destination identity
        String rendered = connection.toString();
        assertFalse(rendered.contains("sk_test_"));
        assertFalse(rendered.contains("whsec_"));
        assertTrue(rendered.contains("[REDACTED]"));

        String targetId = connection.recoveryDestinationIdentity(new ConnectionRef("billing"), Optional.empty());
        assertEquals("stripe:acct_1TpfCloudTest:test:api.stripe.com:billing", targetId);
        assertFalse(targetId.contains("sk_test_"));
    }

    @Test
    void resolvesEnvStyleFallbackSecretsCompatibleWithTpfCloudHydration() {
        SmallRyeConfig config = new SmallRyeConfigBuilder()
            .withSources(new MapBackedConfigSource("app-secrets", Map.of(
                "STRIPE_SECRET_KEY", "sk_live_51fallbacksecret999",
                "STRIPE_WEBHOOK_SECRET", "whsec_live_fallback999"
            ), 280) {})
            .build();

        StripeConfigConnectionResolver resolver = new StripeConfigConnectionResolver(
            config, StripeConfigConnectionResolver.defaultHttpClient());

        AuthenticatedStripeConnection connection = resolver.resolveFromConfig(
            new ConnectionRef("default"), Optional.empty());

        assertEquals("live", connection.keyMode());
        assertTrue(connection.webhookSigningSecret().isPresent());
        assertEquals("[REDACTED]", connection.apiKey().toString());
        assertEquals("[REDACTED]", connection.webhookSigningSecret().orElseThrow().toString());
    }

    @Test
    void failsClosedWhenApiKeyIsMissingWithoutLeakingSecrets() {
        SmallRyeConfig config = new SmallRyeConfigBuilder().build();
        StripeConfigConnectionResolver resolver = new StripeConfigConnectionResolver(
            config, StripeConfigConnectionResolver.defaultHttpClient());

        ConnectionResolutionException failure = assertThrows(
            ConnectionResolutionException.class,
            () -> resolver.resolveFromConfig(new ConnectionRef("missing-conn"), Optional.empty()));
        assertTrue(failure.getMessage().contains("missing-conn"));
    }
}
