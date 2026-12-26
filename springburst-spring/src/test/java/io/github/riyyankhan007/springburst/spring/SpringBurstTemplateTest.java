package io.github.riyyankhan007.springburst.spring;
import static org.junit.jupiter.api.Assertions.*;
import io.github.riyyankhan007.springburst.core.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronizationManager;
class SpringBurstTemplateTest {
    @Test void callerTransactionBypassesAndUnknownScopeBypasses() throws Exception {
        var bulk = new AtomicInteger(); var ind = new AtomicInteger();
        try (var engine = new BurstEngine(Mode.ACTIVE)) {
            var template = new SpringBurstTemplate(engine,
                op -> Optional.of(ScopeKey.publicRead("db","snap")));
            template.register(Operation.<Long,String>builder("products")
                .individual(id -> { ind.incrementAndGet(); return CompletableFuture.completedFuture("v"+id); })
                .bulk(ids -> { bulk.incrementAndGet(); Map<Long,Outcome<String>> m=new HashMap<>();
                    ids.forEach(id->m.put(id,Outcome.found("v"+id))); return CompletableFuture.completedFuture(m); })
                .build());
            TransactionSynchronizationManager.setActualTransactionActive(true);
            try { assertEquals("v1", template.read("products",1L).get(5,TimeUnit.SECONDS)); }
            finally { TransactionSynchronizationManager.setActualTransactionActive(false); }
            assertEquals(0, bulk.get()); assertEquals(1, ind.get());
            var unknown = new SpringBurstTemplate(engine, op -> Optional.empty());
            assertEquals("v2", unknown.read("products",2L).get(5,TimeUnit.SECONDS));
            assertEquals(0, bulk.get());
        }
    }
    static class Bad {
        @BurstRead(operation="x", batchMethod="missing")
        public String read(Long id) { return null; }
    }
    static class Good {
        @BurstRead(operation="x", batchMethod="bulk")
        public CompletableFuture<String> read(Long id) { return CompletableFuture.completedFuture("v"+id); }
        public CompletableFuture<Map<Long,Outcome<String>>> bulk(Set<Long> ids) { return CompletableFuture.completedFuture(Map.of()); }
    }
    @Test void validatorFailsFast() {
        assertFalse(BurstReadValidator.validate(Bad.class).isEmpty());
        assertTrue(BurstReadValidator.validate(Good.class).isEmpty());
        assertThrows(IllegalStateException.class, () -> BurstReadValidator.validateOrThrow(Bad.class));
    }
}
