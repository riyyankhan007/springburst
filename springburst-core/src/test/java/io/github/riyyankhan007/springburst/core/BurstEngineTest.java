package io.github.riyyankhan007.springburst.core;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BurstEngineTest {
    static final ScopeKey S1 = ScopeKey.of("t1", "p1", "db", "snap");
    static final ScopeKey S2 = ScopeKey.of("t2", "p1", "db", "snap");

    static Operation<Long, String> op(AtomicInteger individual, AtomicInteger bulk, Policy policy) {
        return Operation.<Long, String>builder("products")
            .individual(id -> { individual.incrementAndGet(); return CompletableFuture.completedFuture("v" + id); })
            .bulk(ids -> {
                bulk.incrementAndGet();
                Map<Long, Outcome<String>> out = new java.util.HashMap<>();
                for (Long id : ids) out.put(id, id == 404 ? Outcome.notFound() : Outcome.found("v" + id));
                return CompletableFuture.completedFuture(out);
            })
            .policy(policy).build();
    }

    @Test void offAndObserveNeverBulk() throws Exception {
        var ind = new AtomicInteger(); var bulk = new AtomicInteger();
        try (var e = new BurstEngine()) {
            e.register(op(ind, bulk, Policy.defaults()));
            assertEquals("v1", e.submit("products", 1L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            e.setMode(Mode.OBSERVE);
            assertEquals("v2", e.submit("products", 2L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            assertEquals(0, bulk.get()); assertEquals(2, ind.get());
        }
    }

    @Test void batchesAndDeduplicatesWithinScopeOnly() throws Exception {
        var ind = new AtomicInteger(); var bulk = new AtomicInteger();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(op(ind, bulk, new Policy(64, Duration.ofMillis(50), 4096, 16, 8, 16, false, true)));
            var a = e.submit("products", 1L, SubmitOptions.scoped(S1));
            var b = e.submit("products", 1L, SubmitOptions.scoped(S1));
            var c = e.submit("products", 2L, SubmitOptions.scoped(S1));
            var d = e.submit("products", 1L, SubmitOptions.scoped(S2));
            assertEquals("v1", a.get(5, TimeUnit.SECONDS));
            assertEquals("v1", b.get(5, TimeUnit.SECONDS));
            assertEquals("v2", c.get(5, TimeUnit.SECONDS));
            assertEquals("v1", d.get(5, TimeUnit.SECONDS));
            assertEquals(2, bulk.get(), "one batch per scope");
            assertEquals(1, e.metrics().snapshot().deduplicated());
            assertEquals(0, e.queuedKeys());
        }
    }

    @Test void unknownScopeAndCallerTransactionBypass() throws Exception {
        var ind = new AtomicInteger(); var bulk = new AtomicInteger();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(op(ind, bulk, Policy.defaults()));
            assertEquals("v1", e.submit("products", 1L, SubmitOptions.unknownScope()).get(5, TimeUnit.SECONDS));
            assertEquals("v1", e.submit("products", 1L, SubmitOptions.scoped(S1).withCallerTransaction()).get(5, TimeUnit.SECONDS));
            assertEquals(0, bulk.get()); assertEquals(2, ind.get());
        }
    }

    @Test void notFoundIsDistinctAndNoCompletedCache() throws Exception {
        var ind = new AtomicInteger(); var bulk = new AtomicInteger();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(op(ind, bulk, new Policy(1, Duration.ZERO, 100, 4, 4, 4, false, true)));
            var ex = assertThrows(ExecutionException.class,
                () -> e.submit("products", 404L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            assertInstanceOf(Exceptions.NotFoundException.class, ex.getCause());
            assertEquals("v7", e.submit("products", 7L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            assertEquals("v7", e.submit("products", 7L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            assertEquals(3, bulk.get(), "completed values are not cached");
        }
    }

    @Test void unexpectedKeyIsProtocolFailure() {
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(Operation.<Long, String>builder("bad")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> CompletableFuture.completedFuture(Map.of(999L, Outcome.found("x"))))
                .policy(new Policy(1, Duration.ZERO, 100, 4, 4, 4, false, true)).build());
            var ex = assertThrows(ExecutionException.class,
                () -> e.submit("bad", 1L, SubmitOptions.scoped(S1)).get(5, TimeUnit.SECONDS));
            assertInstanceOf(Exceptions.ProtocolException.class, ex.getCause());
        }
    }

    @Test void cancellationOfOneWaiterDoesNotCancelOthers() throws Exception {
        var ind = new AtomicInteger(); var bulk = new AtomicInteger();
        try (var e = new BurstEngine(Mode.ACTIVE)) {
            e.register(op(ind, bulk, new Policy(64, Duration.ofMillis(80), 100, 4, 4, 4, false, true)));
            var a = e.submit("products", 1L, SubmitOptions.scoped(S1));
            var b = e.submit("products", 2L, SubmitOptions.scoped(S1));
            a.cancel(true);
            assertEquals("v2", b.get(5, TimeUnit.SECONDS));
        }
    }

    @Test void boundsRejectAndCloseTerminatesWaiters() {
        var ind = new AtomicInteger(); var bulk = new AtomicInteger();
        var e = new BurstEngine(Mode.ACTIVE);
        e.register(op(ind, bulk, new Policy(64, Duration.ofSeconds(5), 1, 4, 4, 4, false, true)));
        var a = e.submit("products", 1L, SubmitOptions.scoped(S1));
        var rejected = e.submit("products", 2L, SubmitOptions.scoped(S1));
        assertTrue(rejected.isCompletedExceptionally());
        e.close();
        assertTrue(a.isCompletedExceptionally());
    }

    @Test void policyAndScopeValidation() {
        assertThrows(IllegalArgumentException.class,
            () -> new Policy(0, Duration.ZERO, 1, 1, 1, 1, false, true));
        assertThrows(IllegalArgumentException.class, () -> ScopeKey.of(" ", "p", "db", "snap"));
        assertEquals(true, AdaptivePolicy.decide(30, 1.0, 0).bypass());
        assertEquals(false, AdaptivePolicy.decide(30, 8.0, 0).bypass());
    }
}
