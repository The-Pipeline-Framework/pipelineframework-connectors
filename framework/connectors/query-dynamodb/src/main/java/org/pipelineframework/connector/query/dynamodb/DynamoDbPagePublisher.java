package org.pipelineframework.connector.query.dynamodb;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

/**
 * Adapts an AWS SDK v2 {@link SdkPublisher} of DynamoDB items into a single-subscription,
 * demand-aware {@link Flow.Publisher} enforcing Reactive Streams Rule 1.3 signal serialization,
 * ADR-0019 total-order uniqueness, and resource-termination completion (ADR-0105).
 */
final class DynamoDbPagePublisher<T> implements Flow.Publisher<T> {
    private final SdkPublisher<Map<String, AttributeValue>> itemPublisher;
    private final DynamoDbQueryPlan.OrderingGuard orderingGuard;
    private final Function<Map<String, AttributeValue>, T> mapper;
    private final Optional<Integer> semanticLimit;
    private final CompletableFuture<Void> termination = new CompletableFuture<>();
    private final AtomicBoolean subscribed = new AtomicBoolean();

    DynamoDbPagePublisher(
        SdkPublisher<Map<String, AttributeValue>> itemPublisher,
        DynamoDbQueryPlan.OrderingGuard orderingGuard,
        Function<Map<String, AttributeValue>, T> mapper,
        Optional<Integer> semanticLimit
    ) {
        this.itemPublisher = Objects.requireNonNull(itemPublisher, "itemPublisher must not be null");
        this.orderingGuard = Objects.requireNonNull(orderingGuard, "orderingGuard must not be null");
        this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
        this.semanticLimit = Objects.requireNonNull(semanticLimit, "semanticLimit must not be null");
    }

    CompletionStage<Void> termination() {
        return termination;
    }

    @Override
    public void subscribe(Flow.Subscriber<? super T> downstream) {
        Objects.requireNonNull(downstream, "downstream subscriber must not be null");
        if (!subscribed.compareAndSet(false, true)) {
            downstream.onSubscribe(new Flow.Subscription() {
                @Override
                public void request(long n) {
                }

                @Override
                public void cancel() {
                }
            });
            downstream.onError(new IllegalStateException("DynamoDB Query stream supports only one subscription"));
            return;
        }
        try {
            itemPublisher.subscribe(new ItemBridge(downstream));
        } catch (Throwable failure) {
            termination.completeExceptionally(failure);
            throw failure;
        }
    }

    private final class ItemBridge implements Subscriber<Map<String, AttributeValue>>, Flow.Subscription {
        private final Flow.Subscriber<? super T> downstream;
        private final Object signalLock = new Object();
        private final AtomicBoolean terminated = new AtomicBoolean();
        private final AtomicLong emitted = new AtomicLong();
        private final AtomicLong reserved = new AtomicLong();
        private volatile Subscription upstream;
        private boolean emitting;
        private boolean pendingCompletion;
        private Throwable pendingFailure;

        private ItemBridge(Flow.Subscriber<? super T> downstream) {
            this.downstream = downstream;
        }

        @Override
        public void onSubscribe(Subscription subscription) {
            this.upstream = Objects.requireNonNull(subscription, "upstream subscription must not be null");
            downstream.onSubscribe(this);
        }

        @Override
        public void request(long n) {
            if (terminated.get()) {
                return;
            }
            if (n <= 0) {
                fail(new IllegalArgumentException("stream demand must be positive"));
                return;
            }
            Subscription up = upstream;
            if (up == null) {
                return;
            }
            long toRequest = reserveDemand(n);
            if (toRequest == 0) {
                if (semanticLimit.isPresent() && emitted.get() >= semanticLimit.orElseThrow()) {
                    complete();
                }
                return;
            }
            up.request(toRequest);
        }

        private long reserveDemand(long n) {
            if (semanticLimit.isEmpty()) {
                return n;
            }
            long limit = semanticLimit.orElseThrow();
            while (true) {
                long current = reserved.get();
                long remaining = limit - current;
                if (remaining <= 0) {
                    return 0;
                }
                long grant = Math.min(n, remaining);
                if (reserved.compareAndSet(current, current + grant)) {
                    return grant;
                }
            }
        }

        @Override
        public void cancel() {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            Throwable cancelFailure = null;
            try {
                Subscription up = upstream;
                if (up != null) {
                    up.cancel();
                }
            } catch (Throwable failure) {
                cancelFailure = failure;
            } finally {
                synchronized (signalLock) {
                    // Wait for any in-flight downstream signal before completing termination.
                }
                if (cancelFailure != null) {
                    termination.completeExceptionally(cancelFailure);
                } else {
                    termination.complete(null);
                }
            }
        }

        @Override
        public void onNext(Map<String, AttributeValue> item) {
            if (terminated.get()) {
                return;
            }
            T mapped;
            try {
                orderingGuard.validateNext(item);
                mapped = Objects.requireNonNull(mapper.apply(item), "DynamoDB query mapper returned null");
            } catch (Throwable failure) {
                fail(failure);
                return;
            }
            boolean hitLimit;
            synchronized (signalLock) {
                if (terminated.get()) {
                    return;
                }
                long count = emitted.incrementAndGet();
                hitLimit = semanticLimit.isPresent() && count >= semanticLimit.orElseThrow();
                emitting = true;
                try {
                    downstream.onNext(mapped);
                } catch (Throwable failure) {
                    pendingFailure = failure;
                } finally {
                    emitting = false;
                }
                if (pendingFailure != null) {
                    Throwable failure = pendingFailure;
                    pendingFailure = null;
                    pendingCompletion = false;
                    deliverTerminalLocked(failure, true);
                    return;
                }
                if (pendingCompletion || hitLimit) {
                    pendingCompletion = false;
                    deliverTerminalLocked(null, hitLimit);
                }
            }
        }

        @Override
        public void onError(Throwable throwable) {
            signalTerminal(Objects.requireNonNull(throwable, "stream failure must not be null"), false);
        }

        @Override
        public void onComplete() {
            signalTerminal(null, false);
        }

        private void complete() {
            signalTerminal(null, true);
        }

        private void fail(Throwable failure) {
            signalTerminal(Objects.requireNonNull(failure, "stream failure must not be null"), true);
        }

        private void signalTerminal(Throwable failure, boolean cancelUpstream) {
            synchronized (signalLock) {
                if (terminated.get()) {
                    return;
                }
                if (emitting) {
                    if (failure == null) {
                        pendingCompletion = true;
                    } else if (pendingFailure == null) {
                        pendingFailure = failure;
                    }
                    return;
                }
                deliverTerminalLocked(failure, cancelUpstream);
            }
        }

        private void deliverTerminalLocked(Throwable failure, boolean cancelUpstream) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            if (cancelUpstream) {
                try {
                    Subscription up = upstream;
                    if (up != null) {
                        up.cancel();
                    }
                } catch (Throwable ignored) {
                    // Ensure downstream terminal signal and termination future always complete.
                }
            }
            try {
                if (failure == null) {
                    downstream.onComplete();
                } else {
                    downstream.onError(failure);
                }
            } finally {
                if (failure == null) {
                    termination.complete(null);
                } else {
                    termination.completeExceptionally(failure);
                }
            }
        }
    }
}
