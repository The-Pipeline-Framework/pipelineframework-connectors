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
        try {
            cursorStream.subscribe().withSubscriber(new CursorBridge(downstream));
        } catch (Throwable failure) {
            termination.completeExceptionally(failure);
            throw failure;
        }
    }

    private final class CursorBridge implements Flow.Subscriber<Document>, Flow.Subscription {
        private final Flow.Subscriber<? super T> downstream;
        private final Object signalLock = new Object();
        private final AtomicBoolean terminated = new AtomicBoolean();
        private final AtomicLong emitted = new AtomicLong();
        private final AtomicLong reserved = new AtomicLong();
        private volatile Flow.Subscription upstream;
        private boolean emitting;
        private boolean pendingCompletion;
        private Throwable pendingFailure;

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
                Flow.Subscription up = upstream;
                if (up != null) {
                    up.cancel();
                }
            } catch (Throwable failure) {
                cancelFailure = failure;
            } finally {
                synchronized (signalLock) {
                    // Wait for any already-started downstream signal before finishing termination.
                }
                if (cancelFailure != null) {
                    termination.completeExceptionally(cancelFailure);
                } else {
                    termination.complete(null);
                }
            }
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
                    terminateLocked(failure);
                    return;
                }
                if (pendingCompletion || hitLimit) {
                    pendingCompletion = false;
                    terminateLocked(null);
                }
            }
        }

        @Override
        public void onError(Throwable throwable) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            signalTerminal(Objects.requireNonNull(throwable, "stream failure must not be null"));
        }

        @Override
        public void onComplete() {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            signalTerminal(null);
        }

        private void complete() {
            synchronized (signalLock) {
                if (emitting) {
                    pendingCompletion = true;
                    return;
                }
                terminateLocked(null);
            }
        }

        private void fail(Throwable failure) {
            Objects.requireNonNull(failure, "stream failure must not be null");
            synchronized (signalLock) {
                if (emitting) {
                    pendingFailure = failure;
                    return;
                }
                terminateLocked(failure);
            }
        }

        private void terminateLocked(Throwable failure) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }
            try {
                Flow.Subscription up = upstream;
                if (up != null) {
                    up.cancel();
                }
            } catch (Throwable ignored) {
                // Keep termination progressing to downstream and termination stage.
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

        private void signalTerminal(Throwable failure) {
            synchronized (signalLock) {
                if (emitting) {
                    if (failure == null) {
                        pendingCompletion = true;
                    } else {
                        pendingFailure = failure;
                    }
                    return;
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
}
