package org.pipelineframework.connector.asyncapi.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import org.pipelineframework.event.InboundEventAdmissionResult;
import org.pipelineframework.event.InboundEventAdmissionService;
import org.pipelineframework.orchestrator.dto.RunAsyncAcceptedDto;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;

class AwsSqsInboundEventAdapterTest {

    @Test
    void mapsInboundAdmissionDispositionsToSqsAcknowledgeRejectAndRetry() {
        InboundEventAdmissionService admission = mock(InboundEventAdmissionService.class);
        var adapter = new AwsSqsInboundEventAdapter(admission);
        var accepted = new RunAsyncAcceptedDto("exec-1", false, "/status/exec-1", 100L);

        when(admission.admit(eq("orders"), eq("order.created"), eq("MESSAGE"),
                eq("application/json"), any(), eq("{\"orderId\":\"o1\"}".getBytes(StandardCharsets.UTF_8)), any()))
            .thenReturn(Uni.createFrom().item(InboundEventAdmissionResult.accepted(202, accepted)));

        Message msg = Message.builder()
            .messageId("sqs-msg-1")
            .body("{\"orderId\":\"o1\"}")
            .attributesWithStrings(Map.of("MessageDeduplicationId", "broker-dedup-1"))
            .messageAttributes(Map.of(
                "ce-id", MessageAttributeValue.builder().dataType("String").stringValue("evt-1").build(),
                "messageDeduplicationId", MessageAttributeValue.builder().dataType("String").stringValue("spoofed").build(),
                "messageId", MessageAttributeValue.builder().dataType("String").stringValue("spoofed-id").build()))
            .build();
        var disp = adapter.handleMessage("orders", "order.created", msg).await().atMost(Duration.ofSeconds(5));
        assertEquals(AwsSqsInboundDisposition.ACKNOWLEDGE, disp);
        verify(admission).admit(eq("orders"), eq("order.created"), eq("MESSAGE"), eq("application/json"),
            eq(Map.of("ce-id", List.of("evt-1"), "MessageDeduplicationId", List.of("broker-dedup-1"),
                "MessageId", List.of("sqs-msg-1"))),
            eq("{\"orderId\":\"o1\"}".getBytes(StandardCharsets.UTF_8)), any());

        when(admission.admit(eq("orders"), eq("order.created"), eq("MESSAGE"),
                eq("application/cloudevents+json"), any(), any(), any()))
            .thenReturn(Uni.createFrom().item(InboundEventAdmissionResult.unauthenticated()));
        var rejected = adapter.handleRawRecord("orders", "order.created", "{}",
            Map.of("Content-Type", "application/cloudevents+json; charset=utf-8"),
            getClass().getClassLoader()).await().atMost(Duration.ofSeconds(5));
        assertEquals(AwsSqsInboundDisposition.REJECT, rejected);

        when(admission.admit(eq("orders"), eq("order.created"), eq("MESSAGE"),
                eq("application/json"), any(), any(), any()))
            .thenReturn(Uni.createFrom().item(InboundEventAdmissionResult.unavailable()));
        var retry = adapter.handleRawRecord("orders", "order.created", "{}", Map.of(), getClass().getClassLoader())
            .await().atMost(Duration.ofSeconds(5));
        assertEquals(AwsSqsInboundDisposition.RETRY, retry);
    }
}
