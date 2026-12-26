package io.github.riyyankhan007.springburst.core;
/**
 * Conservative, deterministic adaptation. Pure function of observed batch fullness:
 * bypass at sustained low traffic, otherwise use the configured window. Bounded by Policy;
 * never widens size/wait beyond configuration.
 */
public final class AdaptivePolicy {
    private AdaptivePolicy() {}
    public record Decision(boolean bypass, String reason) {}
    public static Decision decide(long batchesObserved, double averageBatchSize, int queueDepth) {
        if (batchesObserved < 20) return new Decision(false, "insufficient-samples");
        if (queueDepth == 0 && averageBatchSize < 1.5) return new Decision(true, "low-traffic-bypass");
        return new Decision(false, "batching-beneficial");
    }
}
