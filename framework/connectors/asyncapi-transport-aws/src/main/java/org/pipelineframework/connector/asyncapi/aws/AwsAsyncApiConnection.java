package org.pipelineframework.connector.asyncapi.aws;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import org.pipelineframework.connector.asyncapi.AsyncApiConnection;
import org.pipelineframework.connector.asyncapi.AsyncApiProtocol;
import software.amazon.awssdk.services.eventbridge.EventBridgeClient;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sqs.SqsClient;

/** Host-owned AWS messaging connection (EventBridge, SQS, or SNS). The Connector never closes borrowed clients. */
public sealed interface AwsAsyncApiConnection extends AsyncApiConnection
    permits AwsAsyncApiConnection.EventBridge, AwsAsyncApiConnection.Sqs, AwsAsyncApiConnection.Sns {

    record EventBridge(
        EventBridgeClient client,
        String eventBusName,
        Set<String> securityCapabilities,
        Optional<String> defaultCloudEventsSource
    ) implements AwsAsyncApiConnection {
        public EventBridge {
            client = Objects.requireNonNull(client, "EventBridgeClient must not be null");
            eventBusName = requireText(eventBusName, "eventBusName");
            securityCapabilities = Set.copyOf(Objects.requireNonNull(securityCapabilities, "securityCapabilities"));
            defaultCloudEventsSource = Objects.requireNonNull(defaultCloudEventsSource, "defaultCloudEventsSource")
                .map(String::trim).filter(v -> !v.isEmpty());
        }

        @Override
        public String protocol() {
            return AsyncApiProtocol.EVENTBRIDGE;
        }
    }

    record Sqs(
        SqsClient client,
        String queueUrl,
        boolean fifo,
        Set<String> securityCapabilities,
        Optional<String> defaultCloudEventsSource
    ) implements AwsAsyncApiConnection {
        public Sqs {
            client = Objects.requireNonNull(client, "SqsClient must not be null");
            queueUrl = requireText(queueUrl, "queueUrl");
            if (fifo && !queueUrl.endsWith(".fifo")) {
                throw new IllegalArgumentException("SQS FIFO connection requires a .fifo queueUrl");
            }
            if (!fifo && queueUrl.endsWith(".fifo")) {
                throw new IllegalArgumentException("SQS Standard connection must not target a .fifo queueUrl");
            }
            securityCapabilities = Set.copyOf(Objects.requireNonNull(securityCapabilities, "securityCapabilities"));
            defaultCloudEventsSource = Objects.requireNonNull(defaultCloudEventsSource, "defaultCloudEventsSource")
                .map(String::trim).filter(v -> !v.isEmpty());
        }

        @Override
        public String protocol() {
            return fifo ? AsyncApiProtocol.SQS_FIFO : AsyncApiProtocol.SQS;
        }
    }

    record Sns(
        SnsClient client,
        String topicArn,
        boolean fifo,
        Set<String> securityCapabilities,
        Optional<String> defaultCloudEventsSource
    ) implements AwsAsyncApiConnection {
        public Sns {
            client = Objects.requireNonNull(client, "SnsClient must not be null");
            topicArn = requireText(topicArn, "topicArn");
            if (fifo && !topicArn.endsWith(".fifo")) {
                throw new IllegalArgumentException("SNS FIFO connection requires a .fifo topicArn");
            }
            if (!fifo && topicArn.endsWith(".fifo")) {
                throw new IllegalArgumentException("SNS Standard connection must not target a .fifo topicArn");
            }
            securityCapabilities = Set.copyOf(Objects.requireNonNull(securityCapabilities, "securityCapabilities"));
            defaultCloudEventsSource = Objects.requireNonNull(defaultCloudEventsSource, "defaultCloudEventsSource")
                .map(String::trim).filter(v -> !v.isEmpty());
        }

        @Override
        public String protocol() {
            return fifo ? AsyncApiProtocol.SNS_FIFO : AsyncApiProtocol.SNS;
        }
    }

    private static String requireText(String value, String label) {
        String trimmed = Objects.requireNonNull(value, label + " must not be null").trim();
        if (trimmed.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return trimmed;
    }
}
