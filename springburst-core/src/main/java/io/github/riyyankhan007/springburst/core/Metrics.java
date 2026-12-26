package io.github.riyyankhan007.springburst.core;
import java.util.concurrent.atomic.AtomicLong;
/** Aggregate counters only — no keys, scopes, principals or payloads.
 * Reconciliation (ACTIVE admitted path): admitted = succeeded+failed+expired+canceled
 * attributable to admitted waiters once all terminal; bypass/individual outcomes also
 * increment succeeded/failed, so reconcile per-path in tests that use a single path. */
public final class Metrics {
    final AtomicLong submitted=new AtomicLong(), eligible=new AtomicLong(), bypassed=new AtomicLong(),
        admitted=new AtomicLong(), deduplicated=new AtomicLong(), batches=new AtomicLong(),
        uniqueKeys=new AtomicLong(), individualCalls=new AtomicLong(), bulkCalls=new AtomicLong(),
        succeeded=new AtomicLong(), failed=new AtomicLong(), expired=new AtomicLong(),
        rejected=new AtomicLong(), protocolErrors=new AtomicLong(), observedEligible=new AtomicLong(),
        canceled=new AtomicLong(), dispatchedWaiters=new AtomicLong();
    public record Snapshot(long submitted,long eligible,long bypassed,long admitted,long deduplicated,
        long batches,long uniqueKeys,long individualCalls,long bulkCalls,long succeeded,long failed,
        long expired,long rejected,long protocolErrors,long observedEligible,long canceled,long dispatchedWaiters) {}
    public Snapshot snapshot() {
        return new Snapshot(submitted.get(),eligible.get(),bypassed.get(),admitted.get(),deduplicated.get(),
            batches.get(),uniqueKeys.get(),individualCalls.get(),bulkCalls.get(),succeeded.get(),failed.get(),
            expired.get(),rejected.get(),protocolErrors.get(),observedEligible.get(),canceled.get(),dispatchedWaiters.get());
    }
}
