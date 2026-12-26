package io.github.riyyankhan007.springburst.core;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Bounded batching coordinator. One engine per application/registry; no global state.
 *
 * Invariants: default OFF; OBSERVE never calls bulk; unknown scope or caller
 * transaction bypasses to the individual handler; batches never mix operation or
 * scope; identical in-flight keys deduplicate only within the same scope; completed
 * values are never retained (no cache); every admitted waiter reaches exactly one
 * terminal outcome; all queues/state are bounded by {@link Policy}.
 */
public final class BurstEngine implements AutoCloseable {
    private final AtomicReference<Mode> mode;
    private final Metrics metrics = new Metrics();
    private final Object lock = new Object();
    private final Map<String, Operation<?, ?>> operations = new HashMap<>();
    private final Map<QueueKey, QueueState> queues = new HashMap<>();
    private final ScheduledExecutorService scheduler;
    private volatile boolean closed;
    private long pendingWaiters;
    private long batchesObserved;
    private double averageBatchSize;

    private record QueueKey(String operationId, ScopeKey scope) {}

    private static final class Waiter<V> {
        final CompletableFuture<V> future = new CompletableFuture<>();
        final long deadlineNanos;
        Waiter(long deadlineNanos) { this.deadlineNanos = deadlineNanos; }
    }

    private static final class Entry<K, V> {
        final K key;
        final List<Waiter<V>> waiters = new ArrayList<>();
        Entry(K key) { this.key = key; }
    }

    private static final class QueueState {
        final LinkedHashMap<Object, Entry<?, ?>> entries = new LinkedHashMap<>();
        boolean flushScheduled;
        Semaphore inFlight;
    }

    public BurstEngine() { this(Mode.OFF); }

    public BurstEngine(Mode initialMode) {
        this.mode = new AtomicReference<>(Objects.requireNonNull(initialMode));
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "springburst-scheduler");
            t.setDaemon(true);
            return t;
        });
    }

    public Mode mode() { return mode.get(); }

    /** Kill switch / mode change: effective for new submissions immediately. Admitted work drains. */
    public void setMode(Mode newMode) { mode.set(Objects.requireNonNull(newMode)); }

    public Metrics metrics() { return metrics; }

    public <K, V> void register(Operation<K, V> operation) {
        Objects.requireNonNull(operation);
        synchronized (lock) {
            if (closed) throw new IllegalStateException("engine closed");
            if (operations.putIfAbsent(operation.id, operation) != null)
                throw new IllegalArgumentException("duplicate operation id");
        }
    }

    @SuppressWarnings("unchecked")
    public <K, V> CompletableFuture<V> submit(String operationId, K key, SubmitOptions options) {
        Objects.requireNonNull(operationId, "operationId");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(options, "options");
        metrics.submitted.incrementAndGet();
        Operation<K, V> op;
        synchronized (lock) { op = (Operation<K, V>) operations.get(operationId); }
        if (op == null) return CompletableFuture.failedFuture(new IllegalArgumentException("unknown operation"));
        if (closed) return CompletableFuture.failedFuture(new Exceptions.RejectedException("engine-closed"));

        Mode current = mode.get();
        boolean eligible = options.scope() != null && !options.callerTransaction();
        if (current == Mode.OFF || !eligible) {
            metrics.bypassed.incrementAndGet();
            return individual(op, key);
        }
        if (current == Mode.OBSERVE) {
            metrics.eligible.incrementAndGet();
            metrics.observedEligible.incrementAndGet();
            return individual(op, key);
        }
        metrics.eligible.incrementAndGet();
        return admit(op, key, options);
    }

    private <K, V> CompletableFuture<V> individual(Operation<K, V> op, K key) {
        metrics.individualCalls.incrementAndGet();
        try {
            CompletionStage<V> stage = Objects.requireNonNull(op.individual.apply(key), "individual handler returned null");
            return stage.toCompletableFuture().whenComplete((v, e) -> {
                if (e == null) metrics.succeeded.incrementAndGet(); else metrics.failed.incrementAndGet();
            });
        } catch (Throwable t) {
            metrics.failed.incrementAndGet();
            return CompletableFuture.failedFuture(t);
        }
    }

    @SuppressWarnings("unchecked")
    private <K, V> CompletableFuture<V> admit(Operation<K, V> op, K key, SubmitOptions options) {
        Policy policy = op.policy;
        long deadlineNanos = System.nanoTime() + options.deadline().toNanos();
        List<Entry<K, V>> toDispatch = null;
        QueueKey queueKey = new QueueKey(op.id, options.scope());
        Waiter<V> waiter = new Waiter<>(deadlineNanos);
        synchronized (lock) {
            if (closed) return CompletableFuture.failedFuture(new Exceptions.RejectedException("engine-closed"));
            if (policy.adaptive() && AdaptivePolicy.decide(batchesObserved, averageBatchSize, 0).bypass()) {
                metrics.bypassed.incrementAndGet();
                return individual(op, key);
            }
            QueueState queue = queues.get(queueKey);
            if (queue == null) {
                long scopeCount = queues.keySet().stream().filter(q -> q.operationId().equals(op.id)).count();
                if (scopeCount >= policy.maxScopes()) {
                    metrics.rejected.incrementAndGet();
                    return CompletableFuture.failedFuture(new Exceptions.RejectedException("max-scopes"));
                }
                queue = new QueueState();
                queue.inFlight = new Semaphore(policy.maxInFlightBatches());
                queues.put(queueKey, queue);
            }
            Entry<K, V> existing = (Entry<K, V>) queue.entries.get(key);
            if (existing != null) {
                if (existing.waiters.size() >= policy.maxWaitersPerKey()) {
                    metrics.rejected.incrementAndGet();
                    return CompletableFuture.failedFuture(new Exceptions.RejectedException("max-waiters-per-key"));
                }
                existing.waiters.add(waiter);
                pendingWaiters++;
                metrics.admitted.incrementAndGet();
                metrics.deduplicated.incrementAndGet();
                return waiter.future;
            }
            if (pendingWaiters >= policy.maxPending()) {
                metrics.rejected.incrementAndGet();
                return CompletableFuture.failedFuture(new Exceptions.RejectedException("max-pending"));
            }
            Entry<K, V> entry = new Entry<>(key);
            entry.waiters.add(waiter);
            queue.entries.put(key, entry);
            pendingWaiters++;
            metrics.admitted.incrementAndGet();
            if (queue.entries.size() >= policy.maxBatchSize()) {
                toDispatch = drainLocked(queueKey, queue, policy.maxBatchSize());
            } else if (!queue.flushScheduled) {
                queue.flushScheduled = true;
                long delayMs = Math.max(0, policy.maxWait().toMillis());
                try {
                    scheduler.schedule(() -> flush(op, queueKey), delayMs, TimeUnit.MILLISECONDS);
                } catch (RejectedExecutionException e) {
                    toDispatch = drainLocked(queueKey, queue, policy.maxBatchSize());
                }
            }
        }
        if (toDispatch != null) dispatch(op, queueKey, toDispatch);
        return waiter.future;
    }

    @SuppressWarnings("unchecked")
    private <K, V> List<Entry<K, V>> drainLocked(QueueKey queueKey, QueueState queue, int max) {
        List<Entry<K, V>> out = new ArrayList<>();
        var it = queue.entries.entrySet().iterator();
        while (it.hasNext() && out.size() < max) {
            out.add((Entry<K, V>) it.next().getValue());
            it.remove();
        }
        queue.flushScheduled = false;
        if (queue.entries.isEmpty()) queues.remove(queueKey);
        return out;
    }

    private <K, V> void flush(Operation<K, V> op, QueueKey queueKey) {
        List<Entry<K, V>> batch;
        synchronized (lock) {
            QueueState queue = queues.get(queueKey);
            if (queue == null) return;
            batch = drainLocked(queueKey, queue, op.policy.maxBatchSize());
            // Remaining entries (over one batch) get a fresh flush.
            QueueState remaining = queues.get(queueKey);
            if (remaining != null && !remaining.entries.isEmpty() && !remaining.flushScheduled) {
                remaining.flushScheduled = true;
                scheduler.schedule(() -> flush(op, queueKey), 0, TimeUnit.MILLISECONDS);
            }
        }
        if (!batch.isEmpty()) dispatch(op, queueKey, batch);
    }

    private <K, V> void dispatch(Operation<K, V> op, QueueKey queueKey, List<Entry<K, V>> batch) {
        long now = System.nanoTime();
        List<Entry<K, V>> live = new ArrayList<>();
        for (Entry<K, V> entry : batch) {
            List<Waiter<V>> liveWaiters = new ArrayList<>();
            for (Waiter<V> w : entry.waiters) {
                synchronized (lock) { pendingWaiters--; }
                if (w.future.isCancelled()) continue;
                if (now >= w.deadlineNanos) {
                    metrics.expired.incrementAndGet();
                    w.future.completeExceptionally(new Exceptions.DeadlineExceededException());
                    continue;
                }
                liveWaiters.add(w);
            }
            if (!liveWaiters.isEmpty()) {
                Entry<K, V> e = new Entry<>(entry.key);
                e.waiters.addAll(liveWaiters);
                live.add(e);
            }
        }
        if (live.isEmpty()) return;

        Set<K> keys = new LinkedHashSet<>();
        for (Entry<K, V> e : live) keys.add(e.key);
        metrics.batches.incrementAndGet();
        metrics.uniqueKeys.addAndGet(keys.size());
        metrics.bulkCalls.incrementAndGet();
        synchronized (lock) {
            batchesObserved++;
            averageBatchSize = averageBatchSize + (keys.size() - averageBatchSize) / batchesObserved;
        }
        CompletionStage<Map<K, Outcome<V>>> stage;
        try {
            stage = Objects.requireNonNull(op.bulk.apply(Set.copyOf(keys)), "bulk handler returned null");
        } catch (Throwable t) {
            failAll(live, t);
            return;
        }
        stage.whenComplete((result, error) -> {
            if (error != null) { failAll(live, unwrap(error)); return; }
            if (result == null) {
                metrics.protocolErrors.incrementAndGet();
                failAll(live, new Exceptions.ProtocolException("null result map"));
                return;
            }
            for (K returned : result.keySet()) {
                if (!keys.contains(returned)) {
                    metrics.protocolErrors.incrementAndGet();
                    failAll(live, new Exceptions.ProtocolException("unexpected key"));
                    return;
                }
            }
            for (Entry<K, V> entry : live) {
                Outcome<V> outcome = result.get(entry.key);
                if (outcome == null) {
                    if (op.policy.missingKeyIsNotFound()) outcome = Outcome.notFound();
                    else {
                        metrics.protocolErrors.incrementAndGet();
                        completeAll(entry, null, new Exceptions.ProtocolException("missing key"));
                        continue;
                    }
                }
                switch (outcome) {
                    case Outcome.Found<V> f -> completeAll(entry, f.value(), null);
                    case Outcome.NotFound<V> ignored -> completeAll(entry, null, new Exceptions.NotFoundException());
                    case Outcome.Unauthorized<V> ignored -> completeAll(entry, null, new Exceptions.UnauthorizedException());
                    case Outcome.Failed<V> f -> completeAll(entry, null, f.error());
                }
            }
        });
    }

    private <K, V> void completeAll(Entry<K, V> entry, V value, Throwable error) {
        for (Waiter<V> w : entry.waiters) {
            if (error == null) {
                if (w.future.complete(value)) metrics.succeeded.incrementAndGet();
            } else {
                if (w.future.completeExceptionally(error)) metrics.failed.incrementAndGet();
            }
        }
    }

    private <K, V> void failAll(List<Entry<K, V>> batch, Throwable error) {
        for (Entry<K, V> entry : batch) completeAll(entry, null, error);
    }

    private static Throwable unwrap(Throwable t) {
        while ((t instanceof java.util.concurrent.CompletionException) && t.getCause() != null) t = t.getCause();
        return t;
    }

    /** Visible for tests/diagnostics: currently queued unique keys. */
    public int queuedKeys() {
        synchronized (lock) {
            return queues.values().stream().mapToInt(q -> q.entries.size()).sum();
        }
    }

    @Override
    public void close() {
        List<Waiter<?>> stranded = new ArrayList<>();
        synchronized (lock) {
            if (closed) return;
            closed = true;
            for (QueueState queue : queues.values())
                for (Entry<?, ?> entry : queue.entries.values())
                    stranded.addAll(entry.waiters);
            queues.clear();
            pendingWaiters = 0;
        }
        scheduler.shutdownNow();
        Exceptions.RejectedException error = new Exceptions.RejectedException("engine-closed");
        for (Waiter<?> w : stranded) w.future.completeExceptionally(error);
    }

    /** Convenience: submit and block with an explicit timeout. Never call on an event-loop thread. */
    public <K, V> V submitBlocking(String operationId, K key, SubmitOptions options, Duration timeout) throws Exception {
        CompletableFuture<V> future = submit(operationId, key, options);
        return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }
}
