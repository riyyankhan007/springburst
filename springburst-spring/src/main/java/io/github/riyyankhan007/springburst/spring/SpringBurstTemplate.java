package io.github.riyyankhan007.springburst.spring;
import io.github.riyyankhan007.springburst.core.*;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import org.springframework.transaction.support.TransactionSynchronizationManager;
/**
 * Programmatic Spring-facing API. Detects caller-managed transactions via
 * TransactionSynchronizationManager and bypasses batching for them (never
 * propagates/suspends the caller transaction). Unknown scope bypasses.
 */
public final class SpringBurstTemplate {
    private final BurstEngine engine;
    private final ScopeResolver scopeResolver;
    public SpringBurstTemplate(BurstEngine engine, ScopeResolver scopeResolver) {
        this.engine = Objects.requireNonNull(engine);
        this.scopeResolver = Objects.requireNonNull(scopeResolver);
    }
    public BurstEngine engine() { return engine; }
    public <K,V> void register(Operation<K,V> operation) { engine.register(operation); }
    public <K,V> CompletableFuture<V> read(String operationId, K key) {
        return read(operationId, key, Duration.ofSeconds(30));
    }
    public <K,V> CompletableFuture<V> read(String operationId, K key, Duration deadline) {
        boolean inTx = TransactionSynchronizationManager.isActualTransactionActive()
                || TransactionSynchronizationManager.isSynchronizationActive();
        var scope = scopeResolver.resolve(operationId);
        SubmitOptions options = scope
                .map(s -> SubmitOptions.scoped(s, deadline))
                .orElseGet(SubmitOptions::unknownScope);
        if (inTx) options = options.withCallerTransaction();
        return engine.submit(operationId, key, options);
    }
}
