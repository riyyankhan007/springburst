package io.github.riyyankhan007.springburst.core;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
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
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Bounded batching coordinator. One engine per application/registry; no global state.
 *
 * Invariants: default OFF; OBSERVE never calls bulk; unknown scope or caller
 * transaction bypasses to the individual handler; batches never mix operation,
 * operation version or scope; identical keys deduplicate only within the same
 * operation+version+scope, across the whole in-flight lifecycle (queued and
 * dispatched, until terminal cleanup); completed values are never retained
 * (no cache); every admitted waiter reaches exactly one terminal outcome
 * (success, failure, expiry, cancellation or shutdown rejection), claimed
 * atomically so cancellation/timeout/dispatch/completion/close races have a
 * single winner; application callbacks (individual/bulk handlers and waiter
 * completions, which may run dependent stages) never execute while holding
 * the internal coordination lock; all state is bounded by {@link Policy}:
 * pending waiters (including duplicate waiters and dispatched waiters),
 * waiters per key, active scopes, batch size and in-flight batches are all
 * enforced at admission/dispatch. Deadlines are enforced by a 5ms sweeper
 * monotonic deadline sweeper and re-checked after dispatch: a late downstream
 * result never completes an expired waiter successfully.
 */
public final class BurstEngine implements AutoCloseable {
    private final AtomicReference<Mode> mode;
    private final Metrics metrics = new Metrics();
    private final Object lock = new Object();
    private final Map<String, Operation<?, ?>> operations = new HashMap<>();
    private final Map<QueueKey, QueueState> queues = new HashMap<>();
    /** Dedup index over queued AND dispatched entries, removed at terminal cleanup. */
    private final Map<QueueKey, Map<Object, Entry<?, ?>>> inFlightEntries = new HashMap<>();
    private final Map<String, OpStats> stats = new HashMap<>();
    private final ScheduledExecutorService scheduler;
    private volatile boolean closed;
    private long pendingWaiters; // admitted, non-terminal (queued + dispatched, duplicates included)
    /** All admitted non-terminal waiters, for the deadline sweeper. Guarded by lock. */
    private final Set<Waiter<?>> pendingWaiterSet = new HashSet<>();

    private record QueueKey(String operationId, String version, ScopeKey scope) {}

    private static final class OpStats {
        long batchesObserved;
        double ewmaBatchSize;
        boolean bypassing;
        long pendingForOp;
        long bypassedSinceProbe;
    }

    private final class Waiter<V> {
        final CompletableFuture<V> future;
        final long deadlineNanos;
        final AtomicBoolean terminalClaimed = new AtomicBoolean();
        Entry<?, V> entry; // guarded by lock
        String operationId; // guarded by lock
        Waiter(long deadlineNanos) {
            this.deadlineNanos = deadlineNanos;
            this.future = new CompletableFuture<>() {
                @Override public boolean cancel(boolean mayInterruptIfRunning) {
                    if (!claimTerminal()) return false;
                    // Win the claim first, then cancel the future, then clean up
                    // outside any lock held by the caller of cancel().
                    onWaiterTerminal(Waiter.this, Terminal.CANCELED);
                    return super.cancel(mayInterruptIfRunning);
                }
            };
        }
        boolean claimTerminal() { return terminalClaimed.compareAndSet(false, true); }
    }

    private enum Terminal { SUCCEEDED, FAILED, EXPIRED, CANCELED }

    private static final class Entry<K, V> {
        final K key;
        final List<Waiter<V>> waiters = new ArrayList<>();
        boolean dispatched;
        boolean completing;
        Entry<K, V> original; // for dispatch snapshot copies: late duplicate joiners land here
        Entry(K key) { this.key = key; }
    }

    private static final class QueueState {
        final LinkedHashMap<Object, Entry<?, ?>> entries = new LinkedHashMap<>();
        boolean flushScheduled;
        ScheduledFuture<?> flushTask;
        long flushGeneration;
        int inFlightBatches;
    }

    private record Completion<V>(Waiter<V> waiter, V value, Throwable error, boolean expired) {}

    public BurstEngine() { this(Mode.OFF); }

    public BurstEngine(Mode initialMode) {
        this.mode = new AtomicReference<>(Objects.requireNonNull(initialMode));
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "springburst-scheduler");
            t.setDaemon(true);
            return t;
        });
        // One deadline sweeper instead of a scheduled task per waiter: per-waiter
        // timers serialized admission on the scheduler queue and stretched
        // arrivals beyond the batch window, splitting batches (profiling,
        // docs/competitive-validation.md). Expiry precision is <=5ms; dispatch
        // and completion still re-check deadlines exactly.
        this.scheduler.scheduleAtFixedRate(this::sweepDeadlines, 5, 5, TimeUnit.MILLISECONDS);
    }

    private void sweepDeadlines() {
        List<Waiter<?>> due = new ArrayList<>();
        long now = System.nanoTime();
        synchronized (lock) {
            for (Waiter<?> w : pendingWaiterSet)
                if (now >= w.deadlineNanos && !w.terminalClaimed.get()) due.add(w);
        }
        for (Waiter<?> w : due) expire(w);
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
            stats.put(operation.id, new OpStats());
        }
    }

    @SuppressWarnings("unchecked")
    public <K, V> CompletableFuture<V> submit(String operationId, K key, SubmitOptions options) {
        Objects.requireNonNull(operationId, "operationId");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(options, "options");
        metrics.submitted.increment();
        Operation<K, V> op;
        synchronized (lock) { op = (Operation<K, V>) operations.get(operationId); }
        if (op == null) {
            metrics.rejected.increment();
            return CompletableFuture.failedFuture(new IllegalArgumentException("unknown operation"));
        }
        if (closed) {
            metrics.rejected.increment();
            return CompletableFuture.failedFuture(new Exceptions.RejectedException("engine-closed"));
        }
        Mode current = mode.get();
        boolean eligible = options.scope() != null && !options.callerTransaction();
        if (current == Mode.OFF || !eligible) {
            metrics.bypassed.increment();
            return individual(op, key);
        }
        if (current == Mode.OBSERVE) {
            metrics.eligible.increment();
            metrics.observedEligible.increment();
            return individual(op, key);
        }
        metrics.eligible.increment();
        return admit(op, key, options);
    }

    private <K, V> CompletableFuture<V> individual(Operation<K, V> op, K key) {
        metrics.individualCalls.increment();
        try {
            CompletionStage<V> stage = Objects.requireNonNull(op.individual.apply(key), "individual handler returned null");
            return stage.toCompletableFuture().whenComplete((v, e) -> {
                if (e == null) metrics.succeeded.increment();
                else if (e instanceof java.util.concurrent.CancellationException) metrics.canceled.increment();
                else metrics.failed.increment();
            });
        } catch (Throwable t) {
            metrics.failed.increment();
            return CompletableFuture.failedFuture(t);
        }
    }

    @SuppressWarnings("unchecked")
    private <K, V> CompletableFuture<V> admit(Operation<K, V> op, K key, SubmitOptions options) {
        Policy policy = op.policy;
        long now = System.nanoTime();
        long deadlineNanos = now + Math.min(options.deadline().toNanos(), Duration.ofMinutes(10).toNanos());
        QueueKey queueKey = new QueueKey(op.id, op.version, options.scope());
        Waiter<V> waiter = new Waiter<>(deadlineNanos);
        List<Entry<K, V>> toDispatch = null;
        boolean bypassAdaptive = false;
        synchronized (lock) {
            if (closed) {
                metrics.rejected.increment();
                return CompletableFuture.failedFuture(new Exceptions.RejectedException("engine-closed"));
            }
            OpStats st = stats.get(op.id);
            // Global pending bound applies to every waiter, duplicates included,
            // queued and dispatched alike. Per-operation pending uses same bound.
            if (pendingWaiters >= policy.maxPending() || st.pendingForOp >= policy.maxPending()) {
                metrics.rejected.increment();
                return CompletableFuture.failedFuture(new Exceptions.RejectedException("max-pending"));
            }
            Map<Object, Entry<?, ?>> dedup = inFlightEntries.get(queueKey);
            Entry<K, V> existing = dedup == null ? null : (Entry<K, V>) dedup.get(key);
            if (existing != null && existing.completing) existing = null; // completion snapshot taken; start fresh
            if (existing != null) {
                if (existing.waiters.size() >= policy.maxWaitersPerKey()) {
                    metrics.rejected.increment();
                    return CompletableFuture.failedFuture(new Exceptions.RejectedException("max-waiters-per-key"));
                }
                joinLocked(op, waiter, existing);
                metrics.deduplicated.increment();
                return waiter.future;
            }
            if (policy.adaptive()) {
                int queueDepth = actualQueueDepthLocked(op.id);
                double saturation = saturationLocked(op);
                var decision = AdaptivePolicy.decide(new AdaptivePolicy.Observation(
                        st.batchesObserved, st.ewmaBatchSize, queueDepth, saturation, st.bypassing));
                st.bypassing = decision.bypass();
                if (decision.bypass()) {
                    // SB-D14: while bypassing no batches are observed, so EWMA
                    // freezes and queue depth stays 0 -- bypass could never
                    // exit when traffic rises. Re-probe through the batching
                    // path every 100 bypassed submissions to re-measure.
                    if (++st.bypassedSinceProbe >= 100) {
                        st.bypassedSinceProbe = 0;
                        st.bypassing = false;
                    } else bypassAdaptive = true;
                } else st.bypassedSinceProbe = 0;
            }
            if (!bypassAdaptive) {
                QueueState queue = queues.get(queueKey);
                if (queue == null) {
                    if (activeScopesLocked(op.id) >= policy.maxScopes()) {
                        metrics.rejected.increment();
                        return CompletableFuture.failedFuture(new Exceptions.RejectedException("max-scopes"));
                    }
                    queue = new QueueState();
                    queues.put(queueKey, queue);
                }
                Entry<K, V> entry = new Entry<>(key);
                queue.entries.put(key, entry);
                inFlightEntries.computeIfAbsent(queueKey, k -> new HashMap<>()).put(key, entry);
                joinLocked(op, waiter, entry);
                int effectiveMax = AdaptivePolicy.effectiveBatchSize(policy.maxBatchSize(), saturationLocked(op));
                if (queue.entries.size() >= effectiveMax) {
                    toDispatch = tryDrainLocked(op, queueKey, queue);
                } else if (!queue.flushScheduled) {
                    scheduleFlushLocked(op, queueKey, queue, waiter.deadlineNanos);
                }
            }
        }
        if (bypassAdaptive) {
            metrics.bypassed.increment();
            return individual(op, key); // callback outside lock
        }
        if (toDispatch != null && !toDispatch.isEmpty()) dispatch(op, queueKey, toDispatch);
        return waiter.future;
    }

    private <K, V> void joinLocked(Operation<K, V> op, Waiter<V> waiter, Entry<K, V> entry) {
        entry.waiters.add(waiter);
        waiter.entry = entry;
        waiter.operationId = op.id;
        pendingWaiters++;
        pendingWaiterSet.add(waiter);
        stats.get(op.id).pendingForOp++;
        metrics.admitted.increment();
    }

    private int actualQueueDepthLocked(String operationId) {
        int depth = 0;
        for (var e : queues.entrySet())
            if (e.getKey().operationId().equals(operationId)) depth += e.getValue().entries.size();
        return depth;
    }

    private double saturationLocked(Operation<?, ?> op) {
        int inFlight = 0;
        for (var e : queues.entrySet())
            if (e.getKey().operationId().equals(op.id)) inFlight += e.getValue().inFlightBatches;
        return op.policy.maxInFlightBatches() == 0 ? 1.0
                : (double) inFlight / op.policy.maxInFlightBatches();
    }

    private long activeScopesLocked(String operationId) {
        Set<QueueKey> scopes = new HashSet<>();
        for (QueueKey q : queues.keySet()) if (q.operationId().equals(operationId)) scopes.add(q);
        for (QueueKey q : inFlightEntries.keySet()) if (q.operationId().equals(operationId)) scopes.add(q);
        return scopes.size();
    }

    private void scheduleFlushLocked(Operation<?, ?> op, QueueKey queueKey, QueueState queue, long earliestDeadlineNanos) {
        long waitNanos = op.policy.maxWait().toNanos();
        if (op.policy.adaptive()) {
            // Scale the window with observed batch size: at low traffic a full
            // window only adds latency (batches stay tiny); at high traffic the
            // full window is kept for utilization. Never exceeds maxWait.
            OpStats st = stats.get(op.id);
            if (st != null && st.batchesObserved >= 20 && st.ewmaBatchSize < 4.0) {
                // Only at genuinely low traffic: scaling at moderate EWMA
                // shrinks batches, which shrinks EWMA further (feedback loop
                // into bypass, measured in profiling).
                double factor = Math.max(0.1, st.ewmaBatchSize / 8.0);
                waitNanos = (long) (waitNanos * factor);
            }
        }
        long slack = earliestDeadlineNanos - System.nanoTime();
        // Flush by size, age (maxWait) or earliest deadline, whichever first.
        long delay = Math.max(0, Math.min(waitNanos, slack));
        queue.flushScheduled = true;
        long generation = ++queue.flushGeneration;
        try {
            // Capture queue identity + generation: a stale/cancelled flush that
            // was already running must not clobber a newer flush or drain a
            // recreated queue.
            queue.flushTask = scheduler.schedule(() -> flush(op, queueKey, queue, generation), delay, TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException e) {
            queue.flushScheduled = false;
            queue.flushTask = null;
        }
    }

    /** Drain up to effective batch size iff an in-flight slot is available. Caller holds lock. */
    @SuppressWarnings("unchecked")
    private <K, V> List<Entry<K, V>> tryDrainLocked(Operation<K, V> op, QueueKey queueKey, QueueState queue) {
        if (queue.entries.isEmpty()) return List.of();
        if (queue.inFlightBatches >= op.policy.maxInFlightBatches()) {
            // Bounded in-flight: stay queued; completion of a batch re-triggers flush.
            if (!queue.flushScheduled) scheduleFlushLocked(op, queueKey, queue, earliestDeadlineLocked(queue));
            return List.of();
        }
        int max = AdaptivePolicy.effectiveBatchSize(op.policy.maxBatchSize(), saturationLocked(op));
        List<Entry<K, V>> out = new ArrayList<>();
        var it = queue.entries.entrySet().iterator();
        while (it.hasNext() && out.size() < max) {
            Entry<K, V> entry = (Entry<K, V>) it.next().getValue();
            it.remove();
            entry.dispatched = true;
            out.add(entry);
        }
        queue.inFlightBatches++;
        queue.flushScheduled = false;
        queue.flushGeneration++;
        if (queue.flushTask != null) { queue.flushTask.cancel(false); queue.flushTask = null; }
        if (!queue.entries.isEmpty() && !queue.flushScheduled)
            scheduleFlushLocked(op, queueKey, queue, earliestDeadlineLocked(queue));
        return out;
    }

    private long earliestDeadlineLocked(QueueState queue) {
        long earliest = Long.MAX_VALUE;
        for (Entry<?, ?> e : queue.entries.values())
            for (Waiter<?> w : e.waiters) earliest = Math.min(earliest, w.deadlineNanos);
        return earliest == Long.MAX_VALUE ? System.nanoTime() : earliest;
    }

    private <K, V> void flush(Operation<K, V> op, QueueKey queueKey, QueueState expectedQueue, long generation) {
        List<Entry<K, V>> batch;
        synchronized (lock) {
            QueueState queue = queues.get(queueKey);
            if (queue == null || queue != expectedQueue || queue.flushGeneration != generation) return; // stale flush
            queue.flushScheduled = false;
            queue.flushTask = null;
            batch = tryDrainLocked(op, queueKey, queue);
            cleanupQueueLocked(queueKey, queue);
        }
        if (!batch.isEmpty()) dispatch(op, queueKey, batch);
    }

    private void cleanupQueueLocked(QueueKey queueKey, QueueState queue) {
        if (queue.entries.isEmpty() && queue.inFlightBatches == 0 && !queue.flushScheduled)
            queues.remove(queueKey, queue);
    }

    private <K, V> void dispatch(Operation<K, V> op, QueueKey queueKey, List<Entry<K, V>> batch) {
        // Snapshot live waiters; expired/canceled are claimed here or by their own tasks.
        List<Entry<K, V>> live = new ArrayList<>();
        List<Completion<V>> expired = new ArrayList<>();
        long now = System.nanoTime();
        synchronized (lock) {
            for (Entry<K, V> entry : batch) {
                List<Waiter<V>> liveWaiters = new ArrayList<>();
                for (Waiter<V> w : entry.waiters) {
                    if (w.terminalClaimed.get()) continue;
                    if (now >= w.deadlineNanos && w.claimTerminal()) {
                        expired.add(new Completion<>(w, null, new Exceptions.DeadlineExceededException(), true));
                        continue;
                    }
                    liveWaiters.add(w);
                }
                if (!liveWaiters.isEmpty()) {
                    Entry<K, V> e = new Entry<>(entry.key);
                    e.dispatched = true;
                    e.original = entry;
                    e.waiters.addAll(liveWaiters);
                    live.add(e);
                }
            }
        }
        finishWaiters(op, expired);
        if (live.isEmpty()) {
            synchronized (lock) { for (Entry<K, V> e : batch) e.completing = true; }
            finishBatch(op, queueKey, batch);
            return;
        }
        Set<K> keys = new LinkedHashSet<>();
        int waiterCount = 0;
        for (Entry<K, V> e : live) { keys.add(e.key); waiterCount += e.waiters.size(); }
        metrics.batches.increment();
        metrics.uniqueKeys.add(keys.size());
        metrics.bulkCalls.increment();
        metrics.dispatchedWaiters.add(waiterCount);
        synchronized (lock) {
            OpStats st = stats.get(op.id);
            st.batchesObserved++;
            st.ewmaBatchSize = st.batchesObserved == 1 ? keys.size()
                    : st.ewmaBatchSize + 0.2 * (keys.size() - st.ewmaBatchSize);
        }
        CompletionStage<Map<K, Outcome<V>>> stage;
        try {
            stage = Objects.requireNonNull(op.bulk.apply(Set.copyOf(keys)), "bulk handler returned null");
        } catch (Throwable t) {
            completeBatch(op, queueKey, batch, live, null, t);
            return;
        }
        stage.whenComplete((result, error) ->
                completeBatch(op, queueKey, batch, live, result, error == null ? null : unwrap(error)));
    }

    private <K, V> void completeBatch(Operation<K, V> op, QueueKey queueKey, List<Entry<K, V>> batch,
                                      List<Entry<K, V>> live, Map<K, Outcome<V>> result, Throwable error) {
        synchronized (lock) { for (Entry<K, V> e : batch) e.completing = true; }
        Map<Entry<K, V>, List<Waiter<V>>> waitersByEntry = snapshotAllWaiters(live);
        List<Completion<V>> completions = new ArrayList<>();
        long now = System.nanoTime();
        if (error != null) {
            for (Entry<K, V> e : live) for (Waiter<V> w : waitersByEntry.get(e)) claimInto(completions, w, null, error, now);
        } else if (result == null) {
            metrics.protocolErrors.increment();
            var pe = new Exceptions.ProtocolException("null result map");
            for (Entry<K, V> e : live) for (Waiter<V> w : waitersByEntry.get(e)) claimInto(completions, w, null, pe, now);
        } else {
            Set<K> keys = new LinkedHashSet<>();
            for (Entry<K, V> e : live) keys.add(e.key);
            boolean unexpected = result.keySet().stream().anyMatch(k -> !keys.contains(k));
            if (unexpected) {
                metrics.protocolErrors.increment();
                var pe = new Exceptions.ProtocolException("unexpected key");
                for (Entry<K, V> e : live) for (Waiter<V> w : waitersByEntry.get(e)) claimInto(completions, w, null, pe, now);
            } else {
                for (Entry<K, V> entry : live) {
                    Outcome<V> outcome = result.get(entry.key);
                    if (outcome == null) {
                        if (op.policy.missingKeyIsNotFound()) outcome = Outcome.notFound();
                        else {
                            metrics.protocolErrors.increment();
                            var pe = new Exceptions.ProtocolException("missing key");
                            for (Waiter<V> w : waitersByEntry.get(entry)) claimInto(completions, w, null, pe, now);
                            continue;
                        }
                    }
                    switch (outcome) {
                        case Outcome.Found<V> f -> { for (Waiter<V> w : waitersByEntry.get(entry)) claimInto(completions, w, f.value(), null, now); }
                        case Outcome.NotFound<V> ignored -> { var e2 = new Exceptions.NotFoundException(); for (Waiter<V> w : waitersByEntry.get(entry)) claimInto(completions, w, null, e2, now); }
                        case Outcome.Unauthorized<V> ignored -> { var e2 = new Exceptions.UnauthorizedException(); for (Waiter<V> w : waitersByEntry.get(entry)) claimInto(completions, w, null, e2, now); }
                        case Outcome.Failed<V> f -> { for (Waiter<V> w : waitersByEntry.get(entry)) claimInto(completions, w, null, f.error(), now); }
                    }
                }
            }
        }
        // Remove dedup/in-flight state before completing waiters, so a same-key
        // submission after cleanup starts fresh work (no completed-value cache),
        // and waiters that joined while dispatched are already in the snapshot.
        finishBatch(op, queueKey, batch);
        finishWaiters(op, completions);
    }

    /** Waiter snapshots for a whole batch under ONE lock acquisition (was one
     *  per entry, blocking admission during completion). Duplicate waiters may
     *  have joined the original dispatched entry after dispatch; merge them. */
    private <K, V> Map<Entry<K, V>, List<Waiter<V>>> snapshotAllWaiters(List<Entry<K, V>> live) {
        Map<Entry<K, V>, List<Waiter<V>>> out = new IdentityHashMap<>();
        synchronized (lock) {
            for (Entry<K, V> entry : live) {
                List<Waiter<V>> waiters = new ArrayList<>(entry.waiters);
                if (entry.original != null) {
                    Set<Waiter<V>> seen = Collections.newSetFromMap(new IdentityHashMap<>());
                    seen.addAll(waiters);
                    for (Waiter<V> w : entry.original.waiters) if (seen.add(w)) waiters.add(w);
                }
                out.put(entry, waiters);
            }
        }
        return out;
    }

    private <V> void claimInto(List<Completion<V>> out, Waiter<V> w, V value, Throwable error, long now) {
        if (!w.claimTerminal()) return; // canceled/expired/closed already won
        if (now >= w.deadlineNanos) {
            out.add(new Completion<>(w, null, new Exceptions.DeadlineExceededException(), true));
        } else {
            out.add(new Completion<>(w, value, error, false));
        }
    }

    /**
     * Terminal bookkeeping for a whole batch under one lock acquisition, then
     * future completion outside the lock. Per-waiter lock/scan bookkeeping
     * staggered waiter completion and split subsequent batches (profiling).
     */
    private <K, V> void finishWaiters(Operation<K, V> op, List<Completion<V>> completions) {
        if (completions.isEmpty()) return;
        long succeeded = 0, failed = 0, expired = 0;
        synchronized (lock) {
            OpStats st = stats.get(op.id);
            for (Completion<V> c : completions) {
                Waiter<V> w = c.waiter();
                pendingWaiterSet.remove(w);
                if (w.entry != null) { w.entry.waiters.remove(w); w.entry = null; }
                if (c.expired()) expired++; else if (c.error() == null) succeeded++; else failed++;
            }
            pendingWaiters = Math.max(0, pendingWaiters - completions.size());
            if (st != null) st.pendingForOp = Math.max(0, st.pendingForOp - completions.size());
        }
        if (succeeded > 0) metrics.succeeded.add(succeeded);
        if (failed > 0) metrics.failed.add(failed);
        if (expired > 0) metrics.expired.add(expired);
        for (Completion<V> c : completions) {
            if (c.error() == null) c.waiter().future.complete(c.value());
            else c.waiter().future.completeExceptionally(c.error());
        }
    }

    private void expire(Waiter<?> waiter) {
        if (!waiter.claimTerminal()) return;
        onWaiterTerminal(waiter, Terminal.EXPIRED);
        waiter.future.completeExceptionally(new Exceptions.DeadlineExceededException());
    }

    private void onWaiterTerminal(Waiter<?> waiter, Terminal kind) { onWaiterTerminal(waiter, kind, null); }

    private void onWaiterTerminal(Waiter<?> waiter, Terminal kind, Operation<?, ?> opHint) {
        synchronized (lock) {
            pendingWaiters = Math.max(0, pendingWaiters - 1);
            Operation<?, ?> op = opHint;
            if (op == null && waiter.operationId != null) op = operations.get(waiter.operationId);
            pendingWaiterSet.remove(waiter);
            if (op != null) {
                OpStats st = stats.get(op.id);
                if (st != null) st.pendingForOp = Math.max(0, st.pendingForOp - 1);
            }
            // Remove canceled/expired waiter from its queued entry so it retains
            // no memory and an all-terminal entry leaves queue + dedup index.
            Entry<?, ?> entry = waiter.entry;
            if (entry != null) {
                entry.waiters.remove(waiter);
                // Queued empty entry leaves queue+dedup; dispatched entry stays in
                // dedup until batch cleanup so same-key dedup spans in-flight life.
                if (!entry.dispatched && entry.waiters.isEmpty()) removeEntryLocked(entry);
            }
            waiter.entry = null;
        }
        switch (kind) {
            case SUCCEEDED -> metrics.succeeded.increment();
            case FAILED -> metrics.failed.increment();
            case EXPIRED -> metrics.expired.increment();
            case CANCELED -> metrics.canceled.increment();
        }
    }

    private void removeEntryLocked(Entry<?, ?> entry) {
        for (var qe : queues.entrySet()) {
            if (qe.getValue().entries.remove(entry.key, entry)) {
                cleanupQueueLocked(qe.getKey(), qe.getValue());
                break;
            }
        }
        for (var de : inFlightEntries.entrySet()) {
            if (de.getValue().remove(entry.key, entry)) {
                if (de.getValue().isEmpty()) inFlightEntries.remove(de.getKey());
                break;
            }
        }
    }

    /** Release in-flight slot + dedup entries, then flush queued remainder. */
    private <K, V> void finishBatch(Operation<K, V> op, QueueKey queueKey, List<Entry<K, V>> batch) {
        List<Entry<K, V>> next = List.of();
        List<Waiter<V>> orphanedOnClose = new ArrayList<>();
        synchronized (lock) {
            // Late duplicate joiners that arrived after the completion snapshot
            // (or during a live-empty dispatch) are unclaimed: requeue them as a
            // fresh entry instead of stranding them. On close, fail them.
            for (Entry<K, V> e : batch) {
                List<Waiter<V>> late = new ArrayList<>();
                for (Waiter<V> w : e.waiters) if (!w.terminalClaimed.get()) late.add(w);
                if (late.isEmpty()) continue;
                if (closed) { orphanedOnClose.addAll(late); continue; }
                QueueState q = queues.computeIfAbsent(queueKey, k -> new QueueState());
                Entry<K, V> fresh = new Entry<>(e.key);
                fresh.waiters.addAll(late);
                for (Waiter<V> w : late) w.entry = fresh;
                q.entries.put(e.key, fresh);
                inFlightEntries.computeIfAbsent(queueKey, k -> new HashMap<>()).put(e.key, fresh);
                if (!q.flushScheduled) scheduleFlushLocked(op, queueKey, q, earliestDeadlineLocked(q));
            }
            Map<Object, Entry<?, ?>> dedup = inFlightEntries.get(queueKey);
            if (dedup != null) {
                for (Entry<K, V> e : batch) dedup.remove(e.key, e);
                if (dedup.isEmpty()) inFlightEntries.remove(queueKey);
            }
            QueueState queue = queues.get(queueKey);
            if (queue != null) {
                queue.inFlightBatches = Math.max(0, queue.inFlightBatches - 1);
                if (!closed && !queue.entries.isEmpty()) next = tryDrainLocked(op, queueKey, queue);
                cleanupQueueLocked(queueKey, queue);
            }
        }
        for (Waiter<V> w : orphanedOnClose) {
            if (w.claimTerminal()) {
                onWaiterTerminal(w, Terminal.FAILED, op);
                w.future.completeExceptionally(new Exceptions.RejectedException("engine-closed"));
            }
        }
        if (!next.isEmpty()) dispatch(op, queueKey, next);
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

    /** Visible for tests/diagnostics: admitted non-terminal waiters. */
    public long pendingWaiters() { synchronized (lock) { return pendingWaiters; } }

    /** Visible for tests/diagnostics: in-flight batches across queues. */
    public int inFlightBatches() {
        synchronized (lock) {
            return queues.values().stream().mapToInt(q -> q.inFlightBatches).sum();
        }
    }

    @Override
    public void close() {
        List<Waiter<?>> stranded = new ArrayList<>();
        synchronized (lock) {
            if (closed) return;
            closed = true;
            Set<Waiter<?>> seen = new HashSet<>();
            for (QueueState queue : queues.values()) {
                if (queue.flushTask != null) queue.flushTask.cancel(false);
                for (Entry<?, ?> entry : queue.entries.values())
                    for (Waiter<?> w : entry.waiters) if (seen.add(w)) stranded.add(w);
            }
            // Dispatched waiters too: shutdown terminally completes everyone.
            for (Map<Object, Entry<?, ?>> dedup : inFlightEntries.values())
                for (Entry<?, ?> entry : dedup.values())
                    for (Waiter<?> w : entry.waiters) if (seen.add(w)) stranded.add(w);
            queues.clear();
            inFlightEntries.clear();
        }
        scheduler.shutdownNow();
        Exceptions.RejectedException error = new Exceptions.RejectedException("engine-closed");
        for (Waiter<?> w : stranded) {
            if (w.claimTerminal()) {
                onWaiterTerminal(w, Terminal.FAILED);
                w.future.completeExceptionally(error);
            }
        }
    }

    /** Convenience: submit and block with an explicit timeout. Never call on an event-loop thread. */
    public <K, V> V submitBlocking(String operationId, K key, SubmitOptions options, Duration timeout) throws Exception {
        CompletableFuture<V> future = submit(operationId, key, options);
        return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }
}
