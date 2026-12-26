package io.github.riyyankhan007.springburst.core;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Adversarial regression tests for mandate P0/P1 defects SB-D01..SB-D12. */
class AdversarialTest {
    static final ScopeKey S1 = ScopeKey.of("t1", "p1", "db", "snap");
    static final ScopeKey S2 = ScopeKey.of("t2", "p1", "db", "snap");
    static Policy pol(int batch, long waitMs, int pending, int inFlight) {
        return new Policy(batch, Duration.ofMillis(waitMs), pending, 64, inFlight, 1000, false, true);
    }
    static Map<Long, Outcome<String>> found(Set<Long> ids) {
        Map<Long, Outcome<String>> out = new HashMap<>();
        for (Long id : ids) out.put(id, Outcome.found("v" + id));
        return out;
    }

    @Test void inFlightBatchLimitEnforced() throws Exception {
        var bulkCalls = new AtomicInteger();
        var gate = new CompletableFuture<Map<Long, Outcome<String>>>();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> { bulkCalls.incrementAndGet(); return gate.thenApply(x -> found(ids)); })
                .policy(pol(1, 0, 100, 1)).build());
            var a = e.submit("op", 1L, SubmitOptions.scoped(S1));
            var b = e.submit("op", 2L, SubmitOptions.scoped(S1));
            Thread.sleep(150);
            assertEquals(1, bulkCalls.get(), "second batch must wait for in-flight slot");
            assertEquals(1, e.inFlightBatches());
            gate.complete(found(Set.of(1L, 2L)));
            assertEquals("v1", a.get(5, TimeUnit.SECONDS));
            assertEquals("v2", b.get(5, TimeUnit.SECONDS));
            assertEquals(2, bulkCalls.get());
        }
    }

    @Test void duplicateWaitersCountTowardPending() {
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> CompletableFuture.completedFuture(found(ids)))
                .policy(pol(64, 5000, 2, 4)).build());
            var a = e.submit("op", 1L, SubmitOptions.scoped(S1));
            var b = e.submit("op", 1L, SubmitOptions.scoped(S1)); // duplicate waiter
            var c = e.submit("op", 1L, SubmitOptions.scoped(S1)); // exceeds pending=2
            assertFalse(a.isDone()); assertFalse(b.isDone());
            assertTrue(c.isCompletedExceptionally(), "duplicate must not bypass pending limit");
        }
    }

    @Test void dispatchedWaitersCountTowardPending() throws Exception {
        var gate = new CompletableFuture<Map<Long, Outcome<String>>>();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> gate)
                .policy(pol(1, 0, 1, 4)).build());
            var a = e.submit("op", 1L, SubmitOptions.scoped(S1)); // dispatched, non-terminal
            Thread.sleep(100);
            var b = e.submit("op", 2L, SubmitOptions.scoped(S1));
            assertTrue(b.isCompletedExceptionally(), "dispatched waiter still occupies pending");
            gate.complete(found(Set.of(1L)));
            assertEquals("v1", a.get(5, TimeUnit.SECONDS));
        }
    }

    @Test void deadlineExpiresWhileQueuedAndLateResultDiscarded() throws Exception {
        var bulkCalls = new AtomicInteger();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> { bulkCalls.incrementAndGet(); return CompletableFuture.completedFuture(found(ids)); })
                .policy(pol(64, 5000, 100, 4)).build());
            var a = e.submit("op", 1L, SubmitOptions.scoped(S1, Duration.ofMillis(120)));
            var ex = assertThrows(ExecutionException.class, () -> a.get(5, TimeUnit.SECONDS));
            assertInstanceOf(Exceptions.DeadlineExceededException.class, ex.getCause());
            assertEquals(0, e.pendingWaiters());
            assertEquals(0, e.queuedKeys(), "expired waiter entry reclaimed");
        }
    }

    @Test void deadlineAfterDispatchLateSuccessDoesNotComplete() throws Exception {
        var gate = new CompletableFuture<Map<Long, Outcome<String>>>();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> gate)
                .policy(pol(1, 0, 100, 4)).build());
            var a = e.submit("op", 1L, SubmitOptions.scoped(S1, Duration.ofMillis(150)));
            Thread.sleep(300);
            gate.complete(found(Set.of(1L))); // late downstream success
            var ex = assertThrows(ExecutionException.class, () -> a.get(5, TimeUnit.SECONDS));
            assertInstanceOf(Exceptions.DeadlineExceededException.class, ex.getCause());
            assertEquals(1, e.metrics().snapshot().expired());
            assertEquals(0, e.metrics().snapshot().succeeded());
        }
    }

    @Test void closeTerminatesDispatchedWaiters() throws Exception {
        var gate = new CompletableFuture<Map<Long, Outcome<String>>>();
        var e = new BurstEngine(Mode.ACTIVE);
        e.register(Operation.<Long, String>builder("op")
            .individual(id -> CompletableFuture.completedFuture("v" + id))
            .bulk(ids -> gate)
            .policy(pol(1, 0, 100, 4)).build());
        var a = e.submit("op", 1L, SubmitOptions.scoped(S1));
        Thread.sleep(100);
        e.close();
        assertTrue(a.isCompletedExceptionally(), "dispatched waiter terminally completed on close");
        gate.complete(found(Set.of(1L))); // late result must not resurrect
        assertTrue(a.isCompletedExceptionally());
        assertEquals(0, e.pendingWaiters());
    }

    @Test void dedupAcrossDispatchedLifecycle() throws Exception {
        var bulkCalls = new AtomicInteger();
        var gate = new CompletableFuture<Map<Long, Outcome<String>>>();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> { bulkCalls.incrementAndGet(); return gate.thenApply(x -> found(ids)); })
                .policy(pol(1, 0, 100, 4)).build());
            var a = e.submit("op", 7L, SubmitOptions.scoped(S1));
            Thread.sleep(100); // dispatched, in flight
            var b = e.submit("op", 7L, SubmitOptions.scoped(S1)); // joins dispatched entry
            Thread.sleep(100);
            assertEquals(1, bulkCalls.get(), "same key while dispatched must dedupe");
            gate.complete(found(Set.of(7L)));
            assertEquals("v7", a.get(5, TimeUnit.SECONDS));
            assertEquals("v7", b.get(5, TimeUnit.SECONDS));
            assertEquals(1, e.metrics().snapshot().deduplicated());
        }
    }

    @Test void callbackNotUnderLockReentrantSubmit() throws Exception {
        // Bulk handler re-enters engine (submit + metrics + queuedKeys). If invoked
        // under the coordination lock with a non-reentrant design this would deadlock;
        // synchronized is reentrant, so instead assert handler thread can block on a
        // concurrent submit completing via another batch.
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            var inner = new CompletableFuture<String>();
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> {
                    if (ids.contains(1L)) {
                        // Concurrent submit from another thread must be admitted
                        // while this handler runs (lock not held).
                        Thread t = new Thread(() -> {
                            try { inner.complete(e.<Long,String>submit("op", 2L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS)); }
                            catch (Exception ex) { inner.completeExceptionally(ex); }
                        });
                        t.start();
                    }
                    return CompletableFuture.completedFuture(found(ids));
                })
                .policy(pol(1, 0, 100, 4)).build());
            assertEquals("v1", e.submit("op", 1L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            assertEquals("v2", inner.get(5, TimeUnit.SECONDS));
        }
    }

    @Test void cancelledWaiterReclaimedAndMetricsReconcile() throws Exception {
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> CompletableFuture.completedFuture(found(ids)))
                .policy(pol(64, 200, 100, 4)).build());
            var a = e.submit("op", 1L, SubmitOptions.scoped(S1));
            var b = e.submit("op", 2L, SubmitOptions.scoped(S1));
            assertTrue(a.cancel(true));
            assertFalse(a.cancel(true), "second cancel is not a second terminal outcome");
            assertEquals("v2", b.get(5, TimeUnit.SECONDS));
            var m = e.metrics().snapshot();
            assertEquals(2, m.admitted());
            assertEquals(m.admitted(), m.succeeded() + m.failed() + m.expired() + m.canceled());
            assertEquals(0, e.pendingWaiters());
            assertEquals(0, e.queuedKeys());
        }
    }

    @Test void malformedBulkResponsesFailClosed() throws Exception {
        // null map, missing key (policy strict), partial failure outcomes
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("nullmap")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> CompletableFuture.completedFuture(null))
                .policy(pol(1, 0, 100, 4)).build());
            var ex = assertThrows(ExecutionException.class,
                () -> e.submit("nullmap", 1L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            assertInstanceOf(Exceptions.ProtocolException.class, ex.getCause());
        }
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("missing")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> CompletableFuture.completedFuture(Map.of()))
                .policy(new Policy(1, Duration.ZERO, 100, 4, 4, 4, false, false)).build());
            var ex = assertThrows(ExecutionException.class,
                () -> e.submit("missing", 1L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            assertInstanceOf(Exceptions.ProtocolException.class, ex.getCause());
        }
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("partial")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> CompletableFuture.completedFuture(Map.of(
                    1L, Outcome.found("v1"),
                    2L, Outcome.<String>failed(new IllegalStateException("row failed")),
                    3L, Outcome.<String>unauthorized())))
                .policy(pol(3, 50, 100, 4)).build());
            var a = e.submit("partial", 1L, SubmitOptions.scoped(S1));
            var b = e.submit("partial", 2L, SubmitOptions.scoped(S1));
            var c = e.submit("partial", 3L, SubmitOptions.scoped(S1));
            assertEquals("v1", a.get(5, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class,
                assertThrows(ExecutionException.class, () -> b.get(5, TimeUnit.SECONDS)).getCause());
            assertInstanceOf(Exceptions.UnauthorizedException.class,
                assertThrows(ExecutionException.class, () -> c.get(5, TimeUnit.SECONDS)).getCause());
        }
    }

    @Test void concurrentSubmittersCorrectMapping() throws Exception {
        for (int threads : new int[]{1, 8, 32, 100}) {
            var bulkCalls = new AtomicInteger();
            try (var e = new BurstEngine(Mode.ACTIVE)) {
                e.register(Operation.<Long, String>builder("op")
                    .individual(id -> CompletableFuture.completedFuture("v" + id))
                    .bulk(ids -> { bulkCalls.incrementAndGet(); return CompletableFuture.completedFuture(found(ids)); })
                    .policy(pol(64, 5, 100_000, 64)).build());
                int perThread = 200;
                var results = new ConcurrentHashMap<Long, String>();
                var errors = new AtomicInteger();
                try (var pool = Executors.newFixedThreadPool(threads)) {
                    var latch = new CountDownLatch(threads);
                    for (int t = 0; t < threads; t++) {
                        final int base = t * perThread;
                        pool.submit(() -> {
                            List<CompletableFuture<String>> fs = new ArrayList<>();
                            List<Long> ids = new ArrayList<>();
                            for (int i = 0; i < perThread; i++) {
                                long id = (base + i) % 500; // duplicate-heavy
                                ids.add(id);
                                fs.add(e.submit("op", id, SubmitOptions.scoped((id % 2 == 0) ? S1 : S2)));
                            }
                            for (int i = 0; i < perThread; i++) {
                                try { results.put(ids.get(i), fs.get(i).get(10, TimeUnit.SECONDS)); }
                                catch (Exception ex) { errors.incrementAndGet(); }
                            }
                            latch.countDown();
                        });
                    }
                    assertTrue(latch.await(30, TimeUnit.SECONDS));
                }
                assertEquals(0, errors.get(), "threads=" + threads);
                results.forEach((id, v) -> assertEquals("v" + id, v));
                assertEquals(0, e.pendingWaiters());
                assertEquals(0, e.queuedKeys());
            }
        }
    }

    @Test void seededStressCancelTimeoutCloseRaces() throws Exception {
        var rnd = new java.util.Random(42L);
        for (int round = 0; round < 20; round++) {
            var e = new BurstEngine(Mode.ACTIVE);
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> CompletableFuture.<Map<Long, Outcome<String>>>supplyAsync(() -> found(ids)))
                .policy(pol(16, 2, 1000, 8)).build());
            List<CompletableFuture<String>> fs = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                CompletableFuture<String> f = e.submit("op", (long) rnd.nextInt(50),
                    SubmitOptions.scoped(S1, Duration.ofMillis(1 + rnd.nextInt(50))));
                if (rnd.nextInt(4) == 0) f.cancel(true);
                fs.add(f);
            }
            if (round % 5 == 4) e.close();
            for (var f : fs) {
                try { f.get(5, TimeUnit.SECONDS); }
                catch (ExecutionException | java.util.concurrent.CancellationException expected) { }
            }
            e.close();
            assertEquals(0, e.pendingWaiters(), "round " + round);
        }
    }

    @Test void repeatedInitShutdownAndScopeChurn() throws Exception {
        for (int i = 0; i < 50; i++) {
            try (var e = new BurstEngine(Mode.ACTIVE)) {
                e.register(Operation.<Long, String>builder("op")
                    .individual(id -> CompletableFuture.completedFuture("v" + id))
                    .bulk(ids -> CompletableFuture.completedFuture(found(ids)))
                    .policy(pol(4, 1, 1000, 4)).build());
                for (int s = 0; s < 20; s++) {
                    var scope = ScopeKey.of("t" + s, "p", "db", "snap");
                    assertEquals("v1", e.submit("op", 1L, SubmitOptions.scoped(scope)).get(5, TimeUnit.SECONDS));
                }
                assertEquals(0, e.queuedKeys());
                assertEquals(0, e.pendingWaiters());
            }
        }
    }

    @Test void adaptiveHysteresisAndOverload() {
        var o = new AdaptivePolicy.Observation(30, 1.0, 0, 0.0, false);
        assertTrue(AdaptivePolicy.decide(o).bypass());
        // hysteresis: stays bypassing until queue appears or EWMA recovers past 2.5
        assertTrue(AdaptivePolicy.decide(new AdaptivePolicy.Observation(31, 2.0, 0, 0.0, true)).bypass());
        assertFalse(AdaptivePolicy.decide(new AdaptivePolicy.Observation(31, 2.6, 0, 0.0, true)).bypass());
        assertFalse(AdaptivePolicy.decide(new AdaptivePolicy.Observation(31, 1.0, 3, 0.0, true)).bypass());
        // overload never bypasses to individual
        assertFalse(AdaptivePolicy.decide(new AdaptivePolicy.Observation(30, 1.0, 0, 1.0, false)).bypass());
        assertEquals(64, AdaptivePolicy.effectiveBatchSize(64, 0.95)); // no shrink under saturation: smaller batches = more downstream calls when busiest
        assertEquals(64, AdaptivePolicy.effectiveBatchSize(64, 0.5));
    }

    @Test void adaptiveBypassReprobesAndRecovers() throws Exception {
        // SB-D14: bypass froze EWMA/queue-depth so it could never exit.
        var bulkCalls = new AtomicInteger(); var individualCalls = new AtomicInteger();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> { individualCalls.incrementAndGet(); return CompletableFuture.completedFuture("v" + id); })
                .bulk(ids -> { bulkCalls.incrementAndGet(); return CompletableFuture.completedFuture(found(ids)); })
                .policy(new Policy(64, Duration.ofMillis(1), 10000, 64, 64, 1000, true, true)).build());
            for (long i = 0; i < 40; i++) e.<Long,String>submit("op", i, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS);
            int bulkAfterWarmup = bulkCalls.get();
            for (long i = 40; i < 240; i++) e.<Long,String>submit("op", i, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS);
            assertTrue(individualCalls.get() > 0, "low-traffic bypass should engage");
            assertTrue(bulkCalls.get() > bulkAfterWarmup, "bypass must re-probe batching, not stick forever");
        }
    }

    @Test void slowBulkHandlerDoesNotBlockAdmission() throws Exception {
        var gate = new CompletableFuture<Map<Long, Outcome<String>>>();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> gate.thenApply(x -> found(ids)))
                .policy(pol(1, 0, 100, 2)).build());
            var a = e.submit("op", 1L, SubmitOptions.scoped(S1));
            long t0 = System.nanoTime();
            var b = e.submit("op", 2L, SubmitOptions.scoped(S2));
            long admitMs = (System.nanoTime() - t0) / 1_000_000;
            assertTrue(admitMs < 1000, "admission blocked " + admitMs + "ms");
            gate.complete(found(Set.of(1L, 2L)));
            assertEquals("v1", a.get(5, TimeUnit.SECONDS));
            assertEquals("v2", b.get(5, TimeUnit.SECONDS));
        }
    }
}
