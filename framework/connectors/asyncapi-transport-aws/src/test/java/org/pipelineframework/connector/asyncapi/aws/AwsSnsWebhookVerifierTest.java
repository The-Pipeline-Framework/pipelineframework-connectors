package org.pipelineframework.connector.asyncapi.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.pipelineframework.config.pipeline.PipelineJson;
import tools.jackson.databind.node.ObjectNode;

class AwsSnsWebhookVerifierTest {
    private static final String VALID_UUID = "123e4567-e89b-12d3-a456-426614174000";
    private static final String VALID_UUID_2 = "223e4567-e89b-12d3-a456-426614174001";

    @Test
    void verifiesRsaSignatureEnforcesStructuredSignedFieldsExcludesUnsignedAttributesAndRejectsSpoofedUrls() throws Exception {
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        KeyPair kp = kpg.generateKeyPair();
        X509Certificate cert = mock(X509Certificate.class);
        when(cert.getPublicKey()).thenReturn(kp.getPublic());

        var verifier = new AwsSnsWebhookVerifier(url -> cert);

        // 1. Valid SHA256withRSA (SignatureVersion=2) Notification (unsigned MessageAttributes excluded from envelope)
        ObjectNode notification = PipelineJson.mapper().createObjectNode();
        notification.put("Type", "Notification");
        notification.put("MessageId", VALID_UUID);
        notification.put("TopicArn", "arn:aws:sns:us-east-1:123456789012:orders");
        notification.put("Subject", " ");
        notification.put("Message", "{\"orderId\":\"ord-7\"}");
        notification.put("Timestamp", "2026-12-17T12:00:00.000Z");
        notification.put("SignatureVersion", "2");
        notification.put("SigningCertURL", "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-abc.pem");
        ObjectNode attrs = notification.putObject("MessageAttributes");
        attrs.putObject("ce-id").put("Type", "String").put("Value", "untrusted-evt-7");
        notification.put("Signature", sign(kp, "SHA256withRSA",
            AwsSnsWebhookVerifier.buildStringToSign("Notification", notification)));

        var envelope = verifier.verify(notification.toString().getBytes(StandardCharsets.UTF_8));
        var notif = assertInstanceOf(AwsSnsWebhookVerifier.SnsWebhookEnvelope.Notification.class, envelope);
        assertEquals(VALID_UUID, notif.messageId());
        assertEquals(Optional.of(" "), notif.subject());
        assertEquals("{\"orderId\":\"ord-7\"}", notif.message());

        // Mutating unsigned MessageAttributes cannot alter authenticated envelope fields
        attrs.putObject("ce-id").put("Type", "String").put("Value", "forged-evt-999");
        var verifiedAfterAttrMutation = assertInstanceOf(
            AwsSnsWebhookVerifier.SnsWebhookEnvelope.Notification.class,
            verifier.verify(notification.toString().getBytes(StandardCharsets.UTF_8)));
        assertEquals(notif, verifiedAfterAttrMutation);

        // 2. Empty protocol-specific Message is allowed and verified
        ObjectNode emptyMsg = PipelineJson.mapper().createObjectNode();
        emptyMsg.put("Type", "Notification");
        emptyMsg.put("MessageId", VALID_UUID);
        emptyMsg.put("TopicArn", "arn:aws:sns:us-east-1:123456789012:orders");
        emptyMsg.put("Message", "");
        emptyMsg.put("Timestamp", "2026-12-17T12:00:00.000Z");
        emptyMsg.put("SignatureVersion", "2");
        emptyMsg.put("SigningCertURL", "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-abc.pem");
        emptyMsg.put("Signature", sign(kp, "SHA256withRSA",
            AwsSnsWebhookVerifier.buildStringToSign("Notification", emptyMsg)));
        var emptyNotif = assertInstanceOf(AwsSnsWebhookVerifier.SnsWebhookEnvelope.Notification.class,
            verifier.verify(emptyMsg.toString().getBytes(StandardCharsets.UTF_8)));
        assertEquals("", emptyNotif.message());
        assertEquals(Optional.empty(), emptyNotif.subject());

        // 3. Delimiter-boundary shift attack (CWE-347) rejected by strict UUID/ARN/Timestamp checks
        ObjectNode shiftSource = PipelineJson.mapper().createObjectNode();
        shiftSource.put("Type", "Notification");
        shiftSource.put("MessageId", VALID_UUID);
        shiftSource.put("TopicArn", "arn:aws:sns:us-east-1:123456789012:orders");
        shiftSource.put("Message", "safe\nMessageId\nchosen");
        shiftSource.put("Timestamp", "2026-12-17T12:00:00.000Z");
        shiftSource.put("SignatureVersion", "2");
        shiftSource.put("SigningCertURL", "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-abc.pem");
        String validSig = sign(kp, "SHA256withRSA",
            AwsSnsWebhookVerifier.buildStringToSign("Notification", shiftSource));
        shiftSource.put("Signature", validSig);
        shiftSource.put("Message", "safe");
        shiftSource.put("MessageId", "chosen\nMessageId\n" + VALID_UUID);
        assertThrows(IllegalArgumentException.class,
            () -> verifier.verify(shiftSource.toString().getBytes(StandardCharsets.UTF_8)));

        // 4. Valid SubscriptionConfirmation separated from Notification
        ObjectNode sub = PipelineJson.mapper().createObjectNode();
        sub.put("Type", "SubscriptionConfirmation");
        sub.put("MessageId", VALID_UUID_2);
        sub.put("TopicArn", "arn:aws:sns:us-east-1:123456789012:orders");
        sub.put("Token", "confirm-tok");
        sub.put("Message", "You have chosen to subscribe");
        sub.put("SubscribeURL", "https://sns.us-east-1.amazonaws.com/?Action=ConfirmSubscription&Token=confirm-tok");
        sub.put("Timestamp", "2026-12-17T12:00:00.000Z");
        sub.put("SignatureVersion", "2");
        sub.put("SigningCertURL", "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-abc.pem");
        sub.put("Signature", sign(kp, "SHA256withRSA",
            AwsSnsWebhookVerifier.buildStringToSign("SubscriptionConfirmation", sub)));

        var subEnv = verifier.verify(sub.toString().getBytes(StandardCharsets.UTF_8));
        var confirm = assertInstanceOf(AwsSnsWebhookVerifier.SnsWebhookEnvelope.SubscriptionConfirmation.class, subEnv);
        assertEquals("confirm-tok", confirm.token());

        // 5. Tampered payload fails cryptographic signature verification
        notification.put("Message", "{\"orderId\":\"ord-tampered\"}");
        assertThrows(IllegalArgumentException.class,
            () -> verifier.verify(notification.toString().getBytes(StandardCharsets.UTF_8)));

        // 6. SSRF / host-spoofing SigningCertURLs rejected before any cert fetch
        for (String evilUrl : new String[]{
            "http://sns.us-east-1.amazonaws.com/cert.pem",
            "https://sns.us-east-1.amazonaws.com.evil.example/cert.pem",
            "https://evil.example/sns.us-east-1.amazonaws.com/cert.pem",
            "https://user:pass@sns.us-east-1.amazonaws.com/cert.pem",
            "https://sns.us-east-1.amazonaws.com:8443/cert.pem",
            "https://sns.us-east-1.amazonaws.com/cert.pem?x=1",
            "https://sns.us-east-1.amazonaws.com/../secret.pem",
            "https://sns.us-east-1.amazonaws.com/cert.txt"
        }) {
            assertThrows(IllegalArgumentException.class, () -> AwsSnsWebhookVerifier.validateSnsCertUrl(evilUrl),
                "expected rejection for " + evilUrl);
        }
    }

    private static String sign(KeyPair kp, String alg, String text) throws Exception {
        Signature sig = Signature.getInstance(alg);
        sig.initSign(kp.getPrivate());
        sig.update(text.getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(sig.sign());
    }
}
