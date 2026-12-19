package org.pipelineframework.connector.stripe;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

class StripeWebhookVerifierAndBridgeTest {
    private static final Instant NOW = Instant.ofEpochSecond(1_760_000_000L);
    private static final Clock FIXED_CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final StripeSecretValue SECRET_V1 = StripeSecretValue.of("whsec_test_primary_0123456789abcdef");
    private static final StripeSecretValue SECRET_V2 = StripeSecretValue.of("whsec_test_rotated_fedcba9876543210");

    @Test
    void verifiesValidSignatureAndSupportsSecretRotation() {
        byte[] payload = checkoutCompletedJson().getBytes(StandardCharsets.UTF_8);
        StripeWebhookVerifier verifier = new StripeWebhookVerifier(Duration.ofSeconds(300), FIXED_CLOCK);

        String headerV1 = StripeWebhookVerifier.signHeader(NOW.getEpochSecond() - 45, payload, SECRET_V1);
        assertEquals(Instant.ofEpochSecond(NOW.getEpochSecond() - 45), verifier.verify(payload, headerV1, SECRET_V1));

        // Multi-v1 header (first v1 is stale/old secret, second v1 is valid current secret)
        String oldSig = StripeWebhookVerifier.signHeader(NOW.getEpochSecond() - 10, payload, SECRET_V1);
        String newSig = StripeWebhookVerifier.signHeader(NOW.getEpochSecond() - 10, payload, SECRET_V2);
        String combinedHeader = oldSig + "," + newSig.substring(newSig.indexOf("v1="));
        assertEquals(
            Instant.ofEpochSecond(NOW.getEpochSecond() - 10),
            verifier.verify(payload, combinedHeader, SECRET_V2));

        // verifyAny across active + previous secret
        assertEquals(
            Instant.ofEpochSecond(NOW.getEpochSecond() - 45),
            verifier.verifyAny(payload, headerV1, List.of(SECRET_V2, SECRET_V1)));
    }

    @Test
    void rejectsInvalidTamperedReplayedAndFutureSignaturesWithoutLeakingSecret() {
        byte[] payload = checkoutCompletedJson().getBytes(StandardCharsets.UTF_8);
        StripeWebhookVerifier verifier = new StripeWebhookVerifier(Duration.ofSeconds(300), FIXED_CLOCK);

        // Tampered payload
        String validHeader = StripeWebhookVerifier.signHeader(NOW.getEpochSecond(), payload, SECRET_V1);
        byte[] tampered = checkoutCompletedJson().replace("4900", "100").getBytes(StandardCharsets.UTF_8);
        StripeWebhookVerificationException tamperedEx = assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(tampered, validHeader, SECRET_V1));
        assertEquals("invalid-signature", tamperedEx.reasonCode());
        assertFalse(tamperedEx.getMessage().contains("whsec_"));

        // Wrong secret
        StripeWebhookVerificationException wrongSecretEx = assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(payload, validHeader, SECRET_V2));
        assertEquals("invalid-signature", wrongSecretEx.reasonCode());

        // Stale replay beyond tolerance
        String staleHeader = StripeWebhookVerifier.signHeader(NOW.getEpochSecond() - 301, payload, SECRET_V1);
        StripeWebhookVerificationException staleEx = assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(payload, staleHeader, SECRET_V1));
        assertEquals("timestamp-outside-tolerance", staleEx.reasonCode());

        // Future timestamp beyond tolerance
        String futureHeader = StripeWebhookVerifier.signHeader(NOW.getEpochSecond() + 301, payload, SECRET_V1);
        StripeWebhookVerificationException futureEx = assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(payload, futureHeader, SECRET_V1));
        assertEquals("timestamp-outside-tolerance", futureEx.reasonCode());

        // Missing/malformed headers
        assertEquals("missing-signature", assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(payload, "   ", SECRET_V1)).reasonCode());
        assertEquals("missing-timestamp", assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(payload, "v1=" + "a".repeat(64), SECRET_V1)).reasonCode());
        assertEquals("missing-v1-signature", assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(payload, "t=" + NOW.getEpochSecond(), SECRET_V1)).reasonCode());

        // Extreme future timestamp (overflow safety) and excessive v1 fan-out
        assertEquals("timestamp-outside-tolerance", assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(payload, "t=" + Long.MAX_VALUE + ",v1=" + "a".repeat(64), SECRET_V1)).reasonCode());
        String tooManyV1 = "t=" + NOW.getEpochSecond() + (",v1=" + "a".repeat(64)).repeat(9);
        assertEquals("too-many-signatures", assertThrows(
            StripeWebhookVerificationException.class,
            () -> verifier.verify(payload, tooManyV1, SECRET_V1)).reasonCode());
    }

    @Test
    void decodesAllSixCanonicalEventTypesAndIgnoresUnknownFields() {
        StripeWebhookEvent checkout = StripeWebhookDecoder.decode(checkoutCompletedJson().getBytes(StandardCharsets.UTF_8));
        assertEquals("evt_checkout_1", checkout.eventId());
        assertEquals("checkout.session.completed", checkout.eventType());
        assertEquals("CHECKOUT_COMPLETED", checkout.eventCategory());
        assertEquals("cs_test_123", checkout.objectId());
        assertEquals("cus_123", checkout.customerId());
        assertEquals("sub_123", checkout.subscriptionId());
        assertEquals("pi_123", checkout.paymentIntentId());
        assertEquals("paid", checkout.status());
        assertEquals(4900L, checkout.amountMinor());
        assertEquals("usd", checkout.currency());

        StripeWebhookEvent invoicePaid = StripeWebhookDecoder.decode("""
            {
              "id": "evt_inv_paid_1",
              "type": "invoice.paid",
              "created": 1760000010,
              "livemode": false,
              "unknown_root_v2027": {"nested": [1, 2, 3]},
              "data": {
                "object": {
                  "id": "in_900",
                  "customer": "cus_900",
                  "subscription": "sub_900",
                  "payment_intent": "pi_900",
                  "charge": "ch_900",
                  "status": "paid",
                  "amount_paid": 9900,
                  "amount_due": 9900,
                  "currency": "EUR",
                  "brand_new_stripe_field": "ignored-safely"
                }
              }
            }
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals("INVOICE_PAID", invoicePaid.eventCategory());
        assertEquals("in_900", invoicePaid.invoiceId());
        assertEquals("sub_900", invoicePaid.subscriptionId());
        assertEquals(9900L, invoicePaid.amountMinor());
        assertEquals("eur", invoicePaid.currency());

        StripeWebhookEvent invoiceFailed = StripeWebhookDecoder.decode("""
            {"id":"evt_inv_fail_1","type":"invoice.payment_failed","created":1760000020,"livemode":true,
             "data":{"object":{"id":"in_901","customer":"cus_900","status":"open","amount_due":12500,"currency":"usd"}}}
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals("INVOICE_PAYMENT_FAILED", invoiceFailed.eventCategory());
        assertEquals(12500L, invoiceFailed.amountMinor());
        assertTrue(invoiceFailed.livemode());

        StripeWebhookEvent subUpdated = StripeWebhookDecoder.decode("""
            {"id":"evt_sub_upd_1","type":"customer.subscription.updated","created":1760000030,"livemode":false,
             "data":{"object":{"id":"sub_900","customer":"cus_900","latest_invoice":"in_902","status":"past_due"}}}
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals("SUBSCRIPTION_UPDATED", subUpdated.eventCategory());
        assertEquals("sub_900", subUpdated.subscriptionId());
        assertEquals("in_902", subUpdated.invoiceId());
        assertEquals("past_due", subUpdated.status());

        StripeWebhookEvent subDeleted = StripeWebhookDecoder.decode("""
            {"id":"evt_sub_del_1","type":"customer.subscription.deleted","created":1760000040,"livemode":false,
             "data":{"object":{"id":"sub_900","customer":"cus_900","status":"canceled"}}}
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals("SUBSCRIPTION_DELETED", subDeleted.eventCategory());
        assertEquals("canceled", subDeleted.status());

        StripeWebhookEvent chargeRefunded = StripeWebhookDecoder.decode("""
            {"id":"evt_ch_ref_1","type":"charge.refunded","created":1760000050,"livemode":false,
             "data":{"object":{"id":"ch_900","customer":"cus_900","payment_intent":"pi_900","status":"succeeded","amount":9900,"amount_refunded":4500,"currency":"usd"}}}
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals("CHARGE_REFUNDED", chargeRefunded.eventCategory());
        assertEquals("ch_900", chargeRefunded.chargeId());
        assertEquals(4500L, chargeRefunded.amountMinor());

        StripeWebhookEvent unhandled = StripeWebhookDecoder.decode("""
            {"id":"evt_other_1","type":"customer.updated","created":1760000060,"livemode":false,
             "data":{"object":{"id":"cus_900"}}}
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals("UNHANDLED", unhandled.eventCategory());
        assertEquals("customer.updated", unhandled.eventType());

        StripeWebhookEvent subCreated = StripeWebhookDecoder.decode("""
            {"id":"evt_sub_cre_1","type":"customer.subscription.created","created":1760000070,"livemode":false,
             "data":{"object":{"id":"sub_created_900","customer":"cus_900","status":"active"}}}
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals("SUBSCRIPTION_CREATED", subCreated.eventCategory());
        assertEquals("sub_created_900", subCreated.subscriptionId());
        assertEquals("cus_900", subCreated.customerId());
        assertEquals("active", subCreated.status());

        StripeWebhookEvent checkoutWithTax = StripeWebhookDecoder.decode("""
            {"id":"evt_chk_tax_1","type":"checkout.session.completed","created":1760000080,"livemode":false,
             "data":{"object":{"id":"cs_tax_1","customer":"cus_900","subscription":"sub_900",
              "client_reference_id":"org_mokapot_1","payment_status":"paid",
              "amount_subtotal":4900,"amount_total":5929,"total_details":{"amount_tax":1029},"currency":"eur"}}}
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals("org_mokapot_1", checkoutWithTax.clientReferenceId());
        assertEquals(5929L, checkoutWithTax.amountMinor());
        assertEquals(4900L, checkoutWithTax.subtotalMinor());
        assertEquals(1029L, checkoutWithTax.taxMinor());

        StripeWebhookEvent failedWithAttemptsAndBasilTax = StripeWebhookDecoder.decode("""
            {"id":"evt_inv_fail_tax","type":"invoice.payment_failed","created":1760000090,"livemode":false,
             "data":{"object":{"id":"in_fail_900","customer":"cus_900","subscription":"sub_900",
              "attempt_count":3,"amount_due":5929,"subtotal_excluding_tax":4900,
              "total_taxes":[{"amount":1029}],"currency":"eur"}}}
            """.getBytes(StandardCharsets.UTF_8));
        assertEquals(3, failedWithAttemptsAndBasilTax.attemptCount());
        assertEquals(4900L, failedWithAttemptsAndBasilTax.subtotalMinor());
        assertEquals(1029L, failedWithAttemptsAndBasilTax.taxMinor());
    }

    @Test
    void awaitBridgeProjectsDeterministicIdempotencyKeyAndCorrelationWithoutResumeTokens() {
        byte[] payload = checkoutCompletedJson().getBytes(StandardCharsets.UTF_8);
        String header = StripeWebhookVerifier.signHeader(NOW.getEpochSecond(), payload, SECRET_V1);
        StripeWebhookAwaitBridge bridge = new StripeWebhookAwaitBridge(
            new StripeWebhookVerifier(Duration.ofSeconds(300), FIXED_CLOCK));

        StripeWebhookAwaitBridge.VerifiedAwaitCompletion completion =
            bridge.verifyAndProject(payload, header, SECRET_V1);

        assertEquals("stripe-evt-evt_checkout_1", completion.completionIdempotencyKey());
        assertTrue(completion.hasCompleteCorrelation());
        assertEquals(Optional.of("exec-100"), completion.executionId());
        assertEquals(Optional.of("int-200"), completion.interactionId());
        assertEquals(Optional.of("corr-300"), completion.correlationId());
        assertEquals("cs_test_123", completion.event().objectId());

        // Never allow resume tokens in outbound Stripe metadata
        assertThrows(IllegalArgumentException.class, () -> new StripeCreateCheckoutSessionRequest(
            "subscription",
            "cus_123",
            null,
            List.of(new StripeLineItem("price_123", 1)),
            "https://app.example.com/ok",
            "https://app.example.com/cancel",
            null,
            List.of(new StripeMetadataEntry("tpf_resume_token", "secret-token"))));
    }

    private static String checkoutCompletedJson() {
        return """
            {
              "id": "evt_checkout_1",
              "type": "checkout.session.completed",
              "created": 1760000000,
              "livemode": false,
              "future_stripe_envelope_flag": true,
              "data": {
                "object": {
                  "id": "cs_test_123",
                  "customer": "cus_123",
                  "subscription": "sub_123",
                  "payment_intent": "pi_123",
                  "status": "complete",
                  "payment_status": "paid",
                  "amount_total": 4900,
                  "currency": "usd",
                  "metadata": {
                    "tpf_execution_id": "exec-100",
                    "tpf_interaction_id": "int-200",
                    "tpf_correlation_id": "corr-300",
                    "tpf_resume_token": "stripped-if-ever-present"
                  },
                  "unknown_nested_object": {"foo": "bar"}
                }
              }
            }
            """;
    }
}
