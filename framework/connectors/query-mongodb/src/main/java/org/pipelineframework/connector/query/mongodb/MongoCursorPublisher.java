package org.pipelineframework.connector.query.mongodb;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import io.smallrye.mutiny.Multi;
import org.bson.Document;

/**
 * Adapts a MongoDB reactive cursor {@link Multi} to a single-subscription, demand-aware
 * {@link Flow.Publisher} whose resource-termination stage completes only after cursor closure or
 * cancellation (ADR-0019, ADR-0104).
 */
final class MongoCursorPublisher<T> implements Flow.Publisher<T> {
    private final Multi<Document> cursorStream;
    private final MongoQueryPlan.OrderingGuard orderingGuard;
    private final Function<Document, T> mapper;
    private final Optional<Integer> semanticLimit;
    private final CompletableFuture<Void> termination = new CompletableFuture<>();
    private final AtomicBoolean subscribed = new AtomicBoolean();

    MongoCursorPublisher(
        Multi<Document> cursorStream,
        MongoQueryPlan.OrderingGuard orderingGuard,
        Function<Document, T> mapper,
        Optional<Integer> semanticLimit
    ) {
        this.cursorStream = Objects.requireNonNull(cursorStream, "cursorStream must not be null");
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
            downstream.onError(new IllegalStateException("MongoDB Query stream supports only one subscription"));
            return;
        }
        cursorStream.subscribe().withSubscriber(new CursorBridge(downstream));
    }

    private final class CursorBridge implements Flow.Subscriber<Document>, Flow.Subscription {
        private final Flow.Subscriber<? super T> downstream;
        private final AtomicBoolean terminated = new AtomicBoolean();
        private final AtomicLong emitted = new AtomicLong();
        private volatile Flow.Subscription upstream;

        private CursorBridge(Flow.Subscriber<? super T> downstream) {
            this.downstream = downstream;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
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
            Flow.Subscription up = upstream;
            if (up == null) {
                return;
            }
            long toRequest = n;
            if (semanticLimit.isPresent()) {
                long remaining = semanticLimit.orElseThrow() - emitted.get();
                if (remaining <= 0) {
                    complete();
                    return;
                }
                toRequest = Math.min(n, remaining);
            }
            up.request(toRequest);
        }

        @Override
        public void cancel() {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            Flow.Subscription up = upstream;
            if (up != null) {
                up.cancel();
            }
            termination.complete(null);
        }

        @Override
        public void onNext(Document document) {
            if (terminated.get()) {
                return;
            }
            T mapped;
            try {
                orderingGuard.validateNext(document);
                mapped = Objects.requireNonNull(mapper.apply(document), "MongoDB query mapper returned null");
            } catch (Throwable failure) {
                fail(failure);
                return;
            }
            long count = emitted.incrementAndGet();
            downstream.onNext(mapped);
            if (semanticLimit.isPresent() && count >= semanticLimit.orElseThrow()) {
                complete();
            }
        }

        @Override
        public void onError(Throwable throwable) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            downstream.onError(throwable);
            termination.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            downstream.onComplete();
            termination.complete(null);
        }

        private void complete() {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            Flow.Subscription up = upstream;
            if (up != null) {
                up.cancel();
            }
            downstream.onComplete();
            termination.complete(null);
        }

        private void fail(Throwable failure) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            Flow.Subscription up = upstream;
            if (up != null) {
                up.cancel();
            }
            downstream.onError(failure);
            termination.completeExceptionally(failure);
        }
    }
}
