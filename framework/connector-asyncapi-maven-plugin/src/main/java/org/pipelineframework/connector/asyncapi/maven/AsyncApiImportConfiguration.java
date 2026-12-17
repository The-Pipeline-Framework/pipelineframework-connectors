package org.pipelineframework.connector.asyncapi.maven;

import java.util.List;
import java.util.Map;

/** Explicit release-time AsyncAPI 3.0 selection manifest parsed from asyncapi-import.yaml. */
final class AsyncApiImportConfiguration {
    public int schemaVersion;
    public String importId;
    public Source source;
    public List<OperationSelection> operations;
    public List<InboundEventSelection> inboundEvents;

    static final class Source {
        public String snapshot;
        public String closureSha256;
    }

    static final class OperationSelection {
        public SourceOperation source;
        public String operation;
        public int version;
        public String kind;
        public String input;
        public String output;
        public String server;
        public ChannelBindingSelection channelBinding;
        public SecuritySelection security;
        public MessageSelection message;
        public ProviderIdempotencyKeySelection providerIdempotencyKey;
        public AcknowledgementSelection acknowledgement;
        public ReplySelection reply;
    }

    static final class SourceOperation {
        public String operation;
        public String action;
        public String channel;
        public String message;
    }

    static final class ChannelBindingSelection {
        public String protocol;
        public String eventSource;
        public String detailType;
        public String messageGroupIdPath;
        public String partitionKeyPath;
        public String relativePathTemplate;
    }

    static final class SecuritySelection {
        public boolean none;
        public List<String> require;
    }

    static final class MessageSelection {
        public String contentType;
        public String payloadRepresentation;
        public Map<String, String> headerSources;
        public CloudEventsSelection cloudEvents;
    }

    static final class CloudEventsSelection {
        public String mode;
        public String specVersion;
        public String type;
        public String source;
        public String subjectPath;
    }

    static final class ProviderIdempotencyKeySelection {
        public String location;
        public String target;
        public String guarantee;
        public String transform;
    }

    static final class AcknowledgementSelection {
        public String confirmation;
        public String representation;
    }

    static final class ReplySelection {
        public SourceReply source;
        public String callback;
        public String input;
        public String correlationCarrier;
        public ReplyMessageSelection message;
        public ReplyAcknowledgementSelection acknowledgement;
        public SecuritySelection security;
    }

    static final class SourceReply {
        public String channel;
        public String message;
        public String correlationIdLocation;
        public String addressLocation;
    }

    static final class ReplyMessageSelection {
        public String contentType;
        public String representation;
    }

    static final class ReplyAcknowledgementSelection {
        public String status;
    }

    static final class InboundEventSelection {
        public SourceOperation source;
        public String event;
        public int version;
        public String input;
        public String server;
        public String protocol;
        public SecuritySelection security;
        public InboundMessageSelection message;
        public ProviderIdempotencyKeySelection idempotencyKey;
        public ReplyAcknowledgementSelection acknowledgement;
    }

    static final class InboundMessageSelection {
        public String contentType;
        public String representation;
        public String cloudEventsMode;
    }
}
