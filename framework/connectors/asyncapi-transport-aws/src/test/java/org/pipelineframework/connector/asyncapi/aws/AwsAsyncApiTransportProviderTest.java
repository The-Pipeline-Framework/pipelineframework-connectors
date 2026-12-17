package org.pipelineframework.connector.asyncapi.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.asyncapi.AsyncApiAckPin;
import org.pipelineframework.connector.asyncapi.AsyncApiChannelBindingPin;
import org.pipelineframework.connector.asyncapi.AsyncApiCloudEventsPin;
import org.pipelineframework.connector.asyncapi.AsyncApiIdempotencyKeyPin;
import org.pipelineframework.connector.asyncapi.AsyncApiOperationPin;
import org.pipelineframework.connector.asyncapi.AsyncApiPublishRequest;
import org.pipelineframework.connector.asyncapi.AsyncApiPublishResult;
import org.pipelineframework.connector.asyncapi.AsyncApiSecurityConstraint;
import org.pipelineframework.connector.asyncapi.AsyncApiWireSchema;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.eventbridge.EventBridgeClient;
import software.amazon.awssdk.services.eventbridge.model.PutEventsRequest;
import software.amazon.awssdk.services.eventbridge.model.PutEventsResponse;
import software.amazon.awssdk.services.eventbridge.model.PutEventsResultEntry;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;
import software.amazon.awssdk.services.sns.model.PublishResponse;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;

class AwsAsyncApiTransportProviderTest {
    private static final String SHA = "e".repeat(64);
    private static final AsyncApiWireSchema OBJECT = new AsyncApiWireSchema("{\"type\":\"object\"}");

    @Test
    void inspectsEventBridgeFailedEntryCountEvenOnHttp200AndMapsSuccessAndFailures() throws Exception {
        EventBridgeClient client = mock(EventBridgeClient.class);
        var conn = new AwsAsyncApiConnection.EventBridge(client, "orders-bus", Set.of(), Optional.of("urn:acme:orders"));
        var pin = new AsyncApiOperationPin(
            "order.eb", 1, "Order", "Receipt", "orders", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("eventbridge", Optional.of("com.acme.orders"), Optional.of("OrderCreated"),
                Optional.empty(), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), OBJECT, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
        var transport = new AwsAsyncApiTransportProvider(Runnable::run);

        when(client.putEvents(any(PutEventsRequest.class))).thenReturn(PutEventsResponse.builder()
            .failedEntryCount(0)
            .entries(PutEventsResultEntry.builder().eventId("eb-1").build())
            .build());
        var ok = transport.send(req(conn, pin, "{}", Map.of(), Optional.empty(), Optional.empty()))
            .toCompletableFuture().get();
        var accepted = assertInstanceOf(AsyncApiPublishResult.Accepted.class, ok);
        assertEquals("eb-1", accepted.normalizedReceipt().path("brokerMessageId").asString());

        when(client.putEvents(any(PutEventsRequest.class))).thenReturn(PutEventsResponse.builder()
            .failedEntryCount(1)
            .entries(PutEventsResultEntry.builder().errorCode("ThrottlingException").build())
            .build());
        assertInstanceOf(AsyncApiPublishResult.RetryableFailure.class,
            transport.send(req(conn, pin, "{}", Map.of(), Optional.empty(), Optional.empty())).toCompletableFuture().get());

        when(client.putEvents(any(PutEventsRequest.class))).thenReturn(PutEventsResponse.builder()
            .failedEntryCount(1)
            .entries(PutEventsResultEntry.builder().errorCode("MalformedDetail").build())
            .build());
        assertInstanceOf(AsyncApiPublishResult.TerminalFailure.class,
            transport.send(req(conn, pin, "{}", Map.of(), Optional.empty(), Optional.empty())).toCompletableFuture().get());

        when(client.putEvents(any(PutEventsRequest.class))).thenThrow(SdkClientException.create("read timed out"));
        assertInstanceOf(AsyncApiPublishResult.Ambiguous.class,
            transport.send(req(conn, pin, "{}", Map.of(), Optional.empty(), Optional.empty())).toCompletableFuture().get());
    }

    @Test
    void enforcesSqsFifoGroupAndDeduplicationAndSnsFifoAnd256KbLimit() throws Exception {
        SqsClient sqsClient = mock(SqsClient.class);
        when(sqsClient.sendMessage(any(SendMessageRequest.class))).thenReturn(SendMessageResponse.builder()
            .messageId("sqs-1").sequenceNumber("9001").build());
        var sqsConn = new AwsAsyncApiConnection.Sqs(sqsClient, "https://sqs.us-east-1.amazonaws.com/123/risk.fifo",
            true, Set.of(), Optional.empty());
        var sqsPin = new AsyncApiOperationPin(
            "credit.sqs", 1, "Credit", "Receipt", "credit", "creditReq", "application/json",
            new AsyncApiChannelBindingPin("sqs-fifo", Optional.empty(), Optional.empty(),
                Optional.of("/accountId"), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), OBJECT, "asyncapi.credit.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.BROKER_DEDUPLICATION_ID,
                Optional.empty(), AsyncApiIdempotencyKeyPin.Guarantee.BROKER_ENFORCED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
        var transport = new AwsAsyncApiTransportProvider(Runnable::run);

        var ok = transport.send(req(sqsConn, sqsPin, "{\"accountId\":\"acct-1\"}", Map.of("ce-type", "credit"),
            Optional.of("acct-1"), Optional.of("dedup-1"))).toCompletableFuture().get();
        var accepted = assertInstanceOf(AsyncApiPublishResult.Accepted.class, ok);
        assertEquals("sqs-1", accepted.normalizedReceipt().path("brokerMessageId").asString());
        assertEquals("9001", accepted.normalizedReceipt().path("sequenceNumber").asString());
        var captor = ArgumentCaptor.forClass(SendMessageRequest.class);
        verify(sqsClient).sendMessage(captor.capture());
        assertEquals("acct-1", captor.getValue().messageGroupId());
        assertEquals("dedup-1", captor.getValue().messageDeduplicationId());

        // Exceeding 128-char SQS FIFO dedup ID fails closed pre-dispatch.
        var tooLong = transport.send(req(sqsConn, sqsPin, "{}", Map.of(),
            Optional.of("acct-1"), Optional.of("x".repeat(129)))).toCompletableFuture().get();
        assertInstanceOf(AsyncApiPublishResult.TerminalFailure.class, tooLong);

        // Exceeding 256 KB AWS limit fails closed pre-dispatch.
        var huge = transport.send(req(sqsConn, sqsPin, "a".repeat(262_145), Map.of(),
            Optional.of("acct-1"), Optional.of("dedup-2"))).toCompletableFuture().get();
        assertInstanceOf(AsyncApiPublishResult.TerminalFailure.class, huge);

        // SNS FIFO publish works cleanly.
        SnsClient snsClient = mock(SnsClient.class);
        when(snsClient.publish(any(PublishRequest.class))).thenReturn(PublishResponse.builder()
            .messageId("sns-1").sequenceNumber("42").build());
        var snsConn = new AwsAsyncApiConnection.Sns(snsClient, "arn:aws:sns:us-east-1:123:orders.fifo",
            true, Set.of(), Optional.empty());
        var snsPin = new AsyncApiOperationPin(
            "orders.sns", 1, "Order", "Receipt", "orders", "order", "application/json",
            new AsyncApiChannelBindingPin("sns-fifo", Optional.empty(), Optional.empty(),
                Optional.of("/orderId"), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), OBJECT, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
        var snsOk = transport.send(req(snsConn, snsPin, "{\"orderId\":\"o1\"}", Map.of(),
            Optional.of("o1"), Optional.of("dedup-sns"))).toCompletableFuture().get();
        assertEquals("sns-1", assertInstanceOf(AsyncApiPublishResult.Accepted.class, snsOk)
            .normalizedReceipt().path("brokerMessageId").asString());
    }

    @Test
    void propagatesApiCallTimeoutRejectsEventBridgeHeadersAndMaps408ToAmbiguous() throws Exception {
        EventBridgeClient ebClient = mock(EventBridgeClient.class);
        when(ebClient.putEvents(any(PutEventsRequest.class))).thenReturn(PutEventsResponse.builder()
            .failedEntryCount(0)
            .entries(PutEventsResultEntry.builder().eventId("eb-timeout").build())
            .build());
        var ebConn = new AwsAsyncApiConnection.EventBridge(ebClient, "orders-bus", Set.of(), Optional.empty());
        var ebPin = new AsyncApiOperationPin(
            "order.eb", 1, "Order", "Receipt", "orders", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("eventbridge", Optional.of("com.acme.orders"), Optional.of("OrderCreated"),
                Optional.empty(), Optional.empty(), Optional.empty()),
            AsyncApiCloudEventsPin.none(), OBJECT, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
        var transport = new AwsAsyncApiTransportProvider(Runnable::run);

        // Non-empty headers on EventBridge fail closed defensively without dispatching.
        var badHeaders = transport.send(req(ebConn, ebPin, "{}", Map.of("X-Custom", "v"),
            Optional.empty(), Optional.empty())).toCompletableFuture().get();
        assertEquals("aws-eventbridge-headers-unsupported",
            assertInstanceOf(AsyncApiPublishResult.TerminalFailure.class, badHeaders).code());

        // Timeout propagates via AWS SDK overrideConfiguration.apiCallTimeout(); sub-ms positive durations round up to 1ms.
        var ok = transport.send(req(ebConn, ebPin, "{}", Map.of(),
            Optional.empty(), Optional.empty())).toCompletableFuture().get();
        assertInstanceOf(AsyncApiPublishResult.Accepted.class, ok);
        var subMsReq = new AsyncApiPublishRequest<AwsAsyncApiConnection>(ebConn, ebPin,
            "{}".getBytes(StandardCharsets.UTF_8), "application/json", Map.of(), Optional.empty(), Optional.empty(),
            Duration.ofNanos(1), 65536, ConnectorExecutionContext.empty());
        assertInstanceOf(AsyncApiPublishResult.Accepted.class, transport.send(subMsReq).toCompletableFuture().get());
        var ebCaptor = ArgumentCaptor.forClass(PutEventsRequest.class);
        verify(ebClient, org.mockito.Mockito.times(2)).putEvents(ebCaptor.capture());
        assertEquals(Optional.of(Duration.ofSeconds(5)),
            ebCaptor.getAllValues().get(0).overrideConfiguration().flatMap(c -> c.apiCallTimeout()));
        assertEquals(Optional.of(Duration.ofMillis(1)),
            ebCaptor.getAllValues().get(1).overrideConfiguration().flatMap(c -> c.apiCallTimeout()));

        // HTTP 408 AwsServiceException maps to Ambiguous, never TerminalFailure.
        when(ebClient.putEvents(any(PutEventsRequest.class))).thenThrow(
            software.amazon.awssdk.awscore.exception.AwsServiceException.builder()
                .statusCode(408)
                .message("Request Timeout")
                .build());
        var res408 = transport.send(req(ebConn, ebPin, "{}", Map.of(),
            Optional.empty(), Optional.empty())).toCompletableFuture().get();
        assertInstanceOf(AsyncApiPublishResult.Ambiguous.class, res408);
    }

    private static AsyncApiPublishRequest<AwsAsyncApiConnection> req(
        AwsAsyncApiConnection conn,
        AsyncApiOperationPin pin,
        String payload,
        Map<String, String> headers,
        Optional<String> groupId,
        Optional<String> dedupId
    ) {
        return new AsyncApiPublishRequest<>(conn, pin, payload.getBytes(StandardCharsets.UTF_8), "application/json",
            headers, groupId, dedupId, Duration.ofSeconds(5), 65536, ConnectorExecutionContext.empty());
    }
}
