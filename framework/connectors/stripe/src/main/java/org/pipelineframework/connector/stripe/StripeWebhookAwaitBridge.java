package org.pipelineframework.connector.stripe;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Verifies inbound Stripe webhooks and projects them into deterministic TPF {@code Await}
 * completion records. Keeps bearer resume tokens strictly out of Stripe metadata.
 */
public final class StripeWebhookAwaitBridge {
    private final StripeWebhookVerifier verifier;

    public StripeWebhookAwaitBridge() {
        this(new StripeWebhookVerifier());
    }

    public StripeWebhookAwaitBridge(StripeWebhookVerifier verifier) {
        this.verifier = Objects.requireNonNull(verifier, "verifier must not be null");
    }

    /**
     * Verifies {@code Stripe-Signature} against one or more candidate secrets, decodes the canonical
     * {@link StripeWebhookEvent}, and extracts non-secret TPF Await correlation fields.
     */
    public VerifiedAwaitCompletion verifyAndProject(
        byte[] rawPayload,
        String stripeSignatureHeader,
        List<StripeSecretValue> signingSecrets
    ) {
        verifier.verifyAny(rawPayload, stripeSignatureHeader, signingSecrets);
        StripeWebhookEvent event = StripeWebhookDecoder.decode(rawPayload);
        Optional<String> executionId = metadataValue(event.metadata(), StripeValues.META_EXECUTION_ID);
        Optional<String> interactionId = metadataValue(event.metadata(), StripeValues.META_INTERACTION_ID);
        Optional<String> correlationId = metadataValue(event.metadata(), StripeValues.META_CORRELATION_ID);
        String completionIdempotencyKey = "stripe-evt-" + event.eventId();
        return new VerifiedAwaitCompletion(
            completionIdempotencyKey,
            executionId,
            interactionId,
            correlationId,
            event);
    }

    public VerifiedAwaitCompletion verifyAndProject(
        byte[] rawPayload,
        String stripeSignatureHeader,
        StripeSecretValue signingSecret
    ) {
        return verifyAndProject(rawPayload, stripeSignatureHeader, List.of(signingSecret));
    }

    private static Optional<String> metadataValue(List<StripeMetadataEntry> metadata, String key) {
        for (StripeMetadataEntry entry : metadata) {
            if (key.equals(entry.key()) && !entry.value().isBlank()) {
                return Optional.of(entry.value().trim());
            }
        }
        return Optional.empty();
    }

    /**
     * Verified canonical completion projection ready to hand to TPF's Await completion boundary
     * alongside the host-held {@code resumeToken}.
     */
    public record VerifiedAwaitCompletion(
        String completionIdempotencyKey,
        Optional<String> executionId,
        Optional<String> interactionId,
        Optional<String> correlationId,
        StripeWebhookEvent event
    ) {
        public VerifiedAwaitCompletion {
            completionIdempotencyKey = StripeValues.requireNonBlank(
                completionIdempotencyKey, "completionIdempotencyKey");
            executionId = Objects.requireNonNull(executionId, "executionId must not be null");
            interactionId = Objects.requireNonNull(interactionId, "interactionId must not be null");
            correlationId = Objects.requireNonNull(correlationId, "correlationId must not be null");
            event = Objects.requireNonNull(event, "event must not be null");
        }

        public boolean hasCompleteCorrelation() {
            return executionId.isPresent() && interactionId.isPresent() && correlationId.isPresent();
        }
    }
}
