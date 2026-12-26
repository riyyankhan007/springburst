package io.github.riyyankhan007.springburst.core;
/**
 * Bounded, deterministic adaptation with hysteresis. Pure decision function of actual
 * observations (batch count, EWMA batch size, actual queue depth, in-flight saturation)
 * plus previous bypass state. Never widens batch size/wait beyond Policy.
 * Enter bypass: >=20 batches, EWMA size <1.5, empty queue. Exit bypass (hysteresis):
 * queue depth >0 or EWMA size >=2.5. Overload (saturation>=1) never bypasses to
 * individual calls (that would worsen downstream load); admission bounds reject instead.
 */
public final class AdaptivePolicy {
    private AdaptivePolicy() {}
    public record Decision(boolean bypass, String reason) {}
    public record Observation(long batchesObserved, double ewmaBatchSize, int queueDepth,
                              double inFlightSaturation, boolean currentlyBypassing) {}
    public static Decision decide(Observation o) {
        if (o.inFlightSaturation() >= 1.0) return new Decision(false, "overload-no-bypass");
        if (o.currentlyBypassing()) {
            if (o.queueDepth() > 0 || o.ewmaBatchSize() >= 2.5) return new Decision(false, "hysteresis-exit");
            return new Decision(true, "low-traffic-bypass");
        }
        if (o.batchesObserved() < 20) return new Decision(false, "insufficient-samples");
        if (o.queueDepth() == 0 && o.ewmaBatchSize() < 1.5) return new Decision(true, "low-traffic-bypass");
        return new Decision(false, "batching-beneficial");
    }
    /** Back-compat simple form. */
    public static Decision decide(long batchesObserved, double averageBatchSize, int queueDepth) {
        return decide(new Observation(batchesObserved, averageBatchSize, queueDepth, 0.0, false));
    }
    /**
     * Effective batch size: always the configured maximum. Shrinking batches
     * under saturation was measured to increase downstream calls exactly when
     * the downstream is busiest (adaptive arm lost to fixed at high/unique/
     * slow scenarios); overload protection is the in-flight batch bound and
     * admission limits, not smaller batches.
     */
    public static int effectiveBatchSize(int configuredMax, double inFlightSaturation) {
        return configuredMax;
    }
}
