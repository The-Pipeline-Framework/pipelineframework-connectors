package org.pipelineframework.connector.asyncapi.aws;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;

import jakarta.enterprise.context.ApplicationScoped;
import org.pipelineframework.connector.CommandReference;
import org.pipelineframework.connector.CommandReferencePurpose;
import org.pipelineframework.connector.asyncapi.AsyncApiProtocol;
import org.pipelineframework.connector.asyncapi.AsyncApiPublishRequest;
import org.pipelineframework.connector.asyncapi.AsyncApiPublishResult;
import org.pipelineframework.connector.asyncapi.AsyncApiTransportProvider;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.eventbridge.model.PutEventsRequest;
import software.amazon.awssdk.services.eventbridge.model.PutEventsRequestEntry;
import software.amazon.awssdk.services.eventbridge.model.PutEventsResponse;
import software.amazon.awssdk.services.sns.model.PublishRequest;
import software.amazon.awssdk.services.sns.model.PublishResponse;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageResponse;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Lean AWS EventBridge, SQS, and SNS transport provider using borrowed AWS SDK v2 clients. */
@ApplicationScoped
public final class AwsAsyncApiTransportProvider implements AsyncApiTransportProvider<AwsAsyncApiConnection> {
    static final int AWS_MAX_PAYLOAD_BYTES = 262_144;
    private static final int AWS_MAX_MESSAGE_ATTRIBUTES = 10;
    private static final String FIFO_ID_REGEX = "[A-Za-z0-9!#$%&'()*+,\\-./:;<=>?@\\[\\]^_`{|}~]{1,128}";

    private static final Executor VIRTUAL_EXECUTOR = Executors.newVirtualThreadPerTaskExecutor();
    private final Executor blockingExecutor;

    public AwsAsyncApiTransportProvider() {
        this(VIRTUAL_EXECUTOR);
    }

    AwsAsyncApiTransportProvider(Executor blockingExecutor) {
        this.blockingExecutor = java.util.Objects.requireNonNull(blockingExecutor, "blockingExecutor must not be null");
    }

    @Override
    public Set<String> supportedProtocols() {
        return Set.of(
            AsyncApiProtocol.EVENTBRIDGE,
            AsyncApiProtocol.SQS,
            AsyncApiProtocol.SQS_FIFO,
            AsyncApiProtocol.SNS,
            AsyncApiProtocol.SNS_FIFO);
    }

    @Override
    public Class<AwsAsyncApiConnection> connectionType() {
        return AwsAsyncApiConnection.class;
    }

    @Override
    public CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<AwsAsyncApiConnection> request) {
        if (request.payloadBytes().length > AWS_MAX_PAYLOAD_BYTES) {
            return CompletableFuture.completedStage(
                new AsyncApiPublishResult.TerminalFailure("aws-message-exceeds-256kb"));
        }
        return CompletableFuture.supplyAsync(() -> executeBlocking(request), blockingExecutor);
    }

    private AsyncApiPublishResult executeBlocking(AsyncApiPublishRequest<AwsAsyncApiConnection> request) {
        return switch (request.connection()) {
            case AwsAsyncApiConnection.EventBridge eb -> sendEventBridge(eb, request);
            case AwsAsyncApiConnection.Sqs sqs -> sendSqs(sqs, request);
            case AwsAsyncApiConnection.Sns sns -> sendSns(sns, request);
        };
    }

    private AsyncApiPublishResult sendEventBridge(
        AwsAsyncApiConnection.EventBridge eb,
        AsyncApiPublishRequest<AwsAsyncApiConnection> request
    ) {
        if (!request.headers().isEmpty()) {
            return new AsyncApiPublishResult.TerminalFailure("aws-eventbridge-headers-unsupported");
        }
        String detail = new String(request.payloadBytes(), StandardCharsets.UTF_8);
        var binding = request.pin().channelBinding();
        PutEventsRequest put = PutEventsRequest.builder()
            .overrideConfiguration(config -> config.apiCallTimeout(apiCallTimeout(request.sendTimeout())))
            .entries(PutEventsRequestEntry.builder()
                .eventBusName(eb.eventBusName())
                .source(binding.eventSource().orElseThrow())
                .detailType(binding.detailType().orElseThrow())
                .detail(detail)
                .build())
            .build();
        try {
            PutEventsResponse response = eb.client().putEvents(put);
            if (response == null || response.entries() == null || response.entries().isEmpty()) {
                return new AsyncApiPublishResult.Ambiguous("aws-eventbridge-empty-response");
            }
            var entry = response.entries().getFirst();
            if (response.failedEntryCount() != null && response.failedEntryCount() > 0) {
                String errorCode = entry.errorCode() == null ? "" : entry.errorCode();
                if ("ThrottlingException".equals(errorCode) || "InternalFailure".equals(errorCode)) {
                    return new AsyncApiPublishResult.RetryableFailure("aws-eventbridge-throttled");
                }
                return new AsyncApiPublishResult.TerminalFailure("aws-eventbridge-entry-rejected");
            }
            if (entry.eventId() == null || entry.eventId().isBlank()) {
                return new AsyncApiPublishResult.Ambiguous("aws-eventbridge-missing-event-id");
            }
            ObjectNode receipt = JsonNodeFactory.instance.objectNode()
                .put("accepted", true)
                .put("brokerMessageId", entry.eventId());
            return new AsyncApiPublishResult.Accepted(
                receipt,
                request.pin().acknowledgement().confirmation(),
                List.of(new CommandReference(
                    AsyncApiPublishResult.BROKER_MESSAGE_REFERENCE_KIND,
                    entry.eventId(),
                    CommandReferencePurpose.RECONCILIATION)));
        } catch (AwsServiceException serviceError) {
            return classifyAwsServiceError("eventbridge", serviceError);
        } catch (RuntimeException failure) {
            return new AsyncApiPublishResult.Ambiguous("aws-eventbridge-dispatch-ambiguous");
        }
    }

    private AsyncApiPublishResult sendSqs(
        AwsAsyncApiConnection.Sqs sqs,
        AsyncApiPublishRequest<AwsAsyncApiConnection> request
    ) {
        if (request.headers().size() > AWS_MAX_MESSAGE_ATTRIBUTES) {
            return new AsyncApiPublishResult.TerminalFailure("aws-sqs-too-many-attributes");
        }
        Map<String, MessageAttributeValue> attrs = new LinkedHashMap<>();
        request.headers().forEach((name, value) -> attrs.put(name,
            MessageAttributeValue.builder().dataType("String").stringValue(value).build()));
        SendMessageRequest.Builder builder = SendMessageRequest.builder()
            .overrideConfiguration(config -> config.apiCallTimeout(apiCallTimeout(request.sendTimeout())))
            .queueUrl(sqs.queueUrl())
            .messageBody(new String(request.payloadBytes(), StandardCharsets.UTF_8))
            .messageAttributes(attrs);
        if (sqs.fifo()) {
            String groupId = request.partitionOrGroupKey().orElse("");
            if (!groupId.matches(FIFO_ID_REGEX)) {
                return new AsyncApiPublishResult.TerminalFailure("aws-sqs-invalid-message-group-id");
            }
            builder.messageGroupId(groupId);
            if (request.brokerDeduplicationId().isPresent()) {
                String dedupId = request.brokerDeduplicationId().orElseThrow();
                if (!dedupId.matches(FIFO_ID_REGEX)) {
                    return new AsyncApiPublishResult.TerminalFailure("aws-sqs-invalid-deduplication-id");
                }
                builder.messageDeduplicationId(dedupId);
            }
        }
        try {
            SendMessageResponse response = sqs.client().sendMessage(builder.build());
            if (response == null || response.messageId() == null || response.messageId().isBlank()) {
                return new AsyncApiPublishResult.Ambiguous("aws-sqs-missing-message-id");
            }
            ObjectNode receipt = JsonNodeFactory.instance.objectNode()
                .put("accepted", true)
                .put("brokerMessageId", response.messageId());
            if (response.sequenceNumber() != null && !response.sequenceNumber().isBlank()) {
                receipt.put("sequenceNumber", response.sequenceNumber());
            }
            return new AsyncApiPublishResult.Accepted(
                receipt,
                request.pin().acknowledgement().confirmation(),
                List.of(new CommandReference(
                    AsyncApiPublishResult.BROKER_MESSAGE_REFERENCE_KIND,
                    response.messageId(),
                    CommandReferencePurpose.RECONCILIATION)));
        } catch (AwsServiceException serviceError) {
            return classifyAwsServiceError("sqs", serviceError);
        } catch (RuntimeException failure) {
            return new AsyncApiPublishResult.Ambiguous("aws-sqs-dispatch-ambiguous");
        }
    }

    private AsyncApiPublishResult sendSns(
        AwsAsyncApiConnection.Sns sns,
        AsyncApiPublishRequest<AwsAsyncApiConnection> request
    ) {
        if (request.headers().size() > AWS_MAX_MESSAGE_ATTRIBUTES) {
            return new AsyncApiPublishResult.TerminalFailure("aws-sns-too-many-attributes");
        }
        Map<String, software.amazon.awssdk.services.sns.model.MessageAttributeValue> attrs = new LinkedHashMap<>();
        request.headers().forEach((name, value) -> attrs.put(name,
            software.amazon.awssdk.services.sns.model.MessageAttributeValue.builder()
                .dataType("String").stringValue(value).build()));
        PublishRequest.Builder builder = PublishRequest.builder()
            .overrideConfiguration(config -> config.apiCallTimeout(apiCallTimeout(request.sendTimeout())))
            .topicArn(sns.topicArn())
            .message(new String(request.payloadBytes(), StandardCharsets.UTF_8))
            .messageAttributes(attrs);
        if (sns.fifo()) {
            String groupId = request.partitionOrGroupKey().orElse("");
            if (!groupId.matches(FIFO_ID_REGEX)) {
                return new AsyncApiPublishResult.TerminalFailure("aws-sns-invalid-message-group-id");
            }
            builder.messageGroupId(groupId);
            if (request.brokerDeduplicationId().isPresent()) {
                String dedupId = request.brokerDeduplicationId().orElseThrow();
                if (!dedupId.matches(FIFO_ID_REGEX)) {
                    return new AsyncApiPublishResult.TerminalFailure("aws-sns-invalid-deduplication-id");
                }
                builder.messageDeduplicationId(dedupId);
            }
        }
        try {
            PublishResponse response = sns.client().publish(builder.build());
            if (response == null || response.messageId() == null || response.messageId().isBlank()) {
                return new AsyncApiPublishResult.Ambiguous("aws-sns-missing-message-id");
            }
            ObjectNode receipt = JsonNodeFactory.instance.objectNode()
                .put("accepted", true)
                .put("brokerMessageId", response.messageId());
            if (response.sequenceNumber() != null && !response.sequenceNumber().isBlank()) {
                receipt.put("sequenceNumber", response.sequenceNumber());
            }
            return new AsyncApiPublishResult.Accepted(
                receipt,
                request.pin().acknowledgement().confirmation(),
                List.of(new CommandReference(
                    AsyncApiPublishResult.BROKER_MESSAGE_REFERENCE_KIND,
                    response.messageId(),
                    CommandReferencePurpose.RECONCILIATION)));
        } catch (AwsServiceException serviceError) {
            return classifyAwsServiceError("sns", serviceError);
        } catch (RuntimeException failure) {
            return new AsyncApiPublishResult.Ambiguous("aws-sns-dispatch-ambiguous");
        }
    }

    private static Duration apiCallTimeout(Duration sendTimeout) {
        return sendTimeout.compareTo(Duration.ofMillis(1)) < 0 ? Duration.ofMillis(1) : sendTimeout;
    }

    private static AsyncApiPublishResult classifyAwsServiceError(String service, AwsServiceException error) {
        int status = error.statusCode();
        String code = error.awsErrorDetails() != null && error.awsErrorDetails().errorCode() != null
            ? error.awsErrorDetails().errorCode() : "";
        if (status == 408) {
            return new AsyncApiPublishResult.Ambiguous("aws-" + service + "-ambiguous");
        }
        if (status == 429 || status == 503 || error.isThrottlingException()
            || "ThrottlingException".equals(code) || "RequestThrottled".equals(code)
            || "ServiceUnavailable".equals(code)) {
            return new AsyncApiPublishResult.RetryableFailure("aws-" + service + "-throttled");
        }
        if (status >= 400 && status < 500) {
            return new AsyncApiPublishResult.TerminalFailure("aws-" + service + "-rejected");
        }
        return new AsyncApiPublishResult.Ambiguous("aws-" + service + "-ambiguous");
    }
}
