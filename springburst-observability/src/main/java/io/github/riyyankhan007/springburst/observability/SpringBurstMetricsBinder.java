package io.github.riyyankhan007.springburst.observability;
import io.github.riyyankhan007.springburst.core.BurstEngine;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.util.concurrent.atomic.AtomicLong;
/**
 * Optional Micrometer binding. Bounded cardinality: fixed meter names, no
 * operation/tenant/key tags. Counters are published as gauges over the
 * engine's monotonic aggregate snapshot (reconciles with Metrics.Snapshot).
 */
public final class SpringBurstMetricsBinder implements MeterBinder {
    private final BurstEngine engine;
    public SpringBurstMetricsBinder(BurstEngine engine) { this.engine = engine; }
    @Override public void bindTo(MeterRegistry registry) {
        gauge(registry, "springburst.submitted", () -> engine.metrics().snapshot().submitted());
        gauge(registry, "springburst.admitted", () -> engine.metrics().snapshot().admitted());
        gauge(registry, "springburst.deduplicated", () -> engine.metrics().snapshot().deduplicated());
        gauge(registry, "springburst.bulk.calls", () -> engine.metrics().snapshot().bulkCalls());
        gauge(registry, "springburst.individual.calls", () -> engine.metrics().snapshot().individualCalls());
        gauge(registry, "springburst.succeeded", () -> engine.metrics().snapshot().succeeded());
        gauge(registry, "springburst.failed", () -> engine.metrics().snapshot().failed());
        gauge(registry, "springburst.expired", () -> engine.metrics().snapshot().expired());
        gauge(registry, "springburst.canceled", () -> engine.metrics().snapshot().canceled());
        gauge(registry, "springburst.rejected", () -> engine.metrics().snapshot().rejected());
        gauge(registry, "springburst.protocol.errors", () -> engine.metrics().snapshot().protocolErrors());
        Gauge.builder("springburst.pending.waiters", engine, BurstEngine::pendingWaiters).register(registry);
        Gauge.builder("springburst.inflight.batches", engine, e -> e.inFlightBatches()).register(registry);
        Gauge.builder("springburst.queued.keys", engine, e -> e.queuedKeys()).register(registry);
    }
    private void gauge(MeterRegistry r, String name, java.util.function.LongSupplier s) {
        Gauge.builder(name, s, java.util.function.LongSupplier::getAsLong).register(r);
    }
}
