package io.github.riyyankhan007.springburst.core;
import java.util.concurrent.atomic.LongAdder;
/** Aggregate counters only — no keys, scopes, principals or payloads.
 * Reconciliation (ACTIVE admitted path): admitted = succeeded+failed+expired+canceled
 * attributable to admitted waiters once all terminal; bypass/individual outcomes also
 * increment succeeded/failed, so reconcile per-path in tests that use a single path. */
public final class Metrics {
    final LongAdder submitted=new LongAdder(), eligible=new LongAdder(), bypassed=new LongAdder(),
        admitted=new LongAdder(), deduplicated=new LongAdder(), batches=new LongAdder(),
        uniqueKeys=new LongAdder(), individualCalls=new LongAdder(), bulkCalls=new LongAdder(),
        succeeded=new LongAdder(), failed=new LongAdder(), expired=new LongAdder(),
        rejected=new LongAdder(), protocolErrors=new LongAdder(), observedEligible=new LongAdder(),
        canceled=new LongAdder(), dispatchedWaiters=new LongAdder();
    public record Snapshot(long submitted,long eligible,long bypassed,long admitted,long deduplicated,
        long batches,long uniqueKeys,long individualCalls,long bulkCalls,long succeeded,long failed,
        long expired,long rejected,long protocolErrors,long observedEligible,long canceled,long dispatchedWaiters) {}
    public Snapshot snapshot() {
        return new Snapshot(submitted.sum(),eligible.sum(),bypassed.sum(),admitted.sum(),deduplicated.sum(),
            batches.sum(),uniqueKeys.sum(),individualCalls.sum(),bulkCalls.sum(),succeeded.sum(),failed.sum(),
            expired.sum(),rejected.sum(),protocolErrors.sum(),observedEligible.sum(),canceled.sum(),dispatchedWaiters.sum());
    }
}
