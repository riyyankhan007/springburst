package io.github.riyyankhan007.springburst.core;
import java.time.Duration;
import java.util.Objects;
/** Bounded batching policy. Every limit is finite and validated. */
public record Policy(int maxBatchSize, Duration maxWait, int maxPending, int maxScopes,
                     int maxInFlightBatches, int maxWaitersPerKey, boolean adaptive,
                     boolean missingKeyIsNotFound) {
    public Policy {
        Objects.requireNonNull(maxWait, "maxWait");
        if (maxBatchSize < 1 || maxBatchSize > 10_000) throw new IllegalArgumentException("maxBatchSize 1..10000");
        if (maxWait.isNegative() || maxWait.compareTo(Duration.ofSeconds(5)) > 0) throw new IllegalArgumentException("maxWait 0..5s");
        if (maxPending < 1 || maxPending > 1_000_000) throw new IllegalArgumentException("maxPending out of range");
        if (maxScopes < 1 || maxScopes > 100_000) throw new IllegalArgumentException("maxScopes out of range");
        if (maxInFlightBatches < 1 || maxInFlightBatches > 10_000) throw new IllegalArgumentException("maxInFlightBatches out of range");
        if (maxWaitersPerKey < 1 || maxWaitersPerKey > 100_000) throw new IllegalArgumentException("maxWaitersPerKey out of range");
    }
    public static Policy defaults() {
        return new Policy(64, Duration.ofMillis(2), 4096, 1024, 64, 1024, false, true);
    }
    public Policy withAdaptive(boolean a) {
        return new Policy(maxBatchSize, maxWait, maxPending, maxScopes, maxInFlightBatches, maxWaitersPerKey, a, missingKeyIsNotFound);
    }
}
