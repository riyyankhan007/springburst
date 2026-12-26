package io.github.riyyankhan007.springburst.core;
import java.time.Duration;
import java.util.Objects;
/** Per-submission context captured immutably before any thread hop. */
public record SubmitOptions(ScopeKey scope, boolean callerTransaction, Duration deadline) {
    public SubmitOptions {
        Objects.requireNonNull(deadline, "deadline");
        if (deadline.isZero() || deadline.isNegative() || deadline.compareTo(Duration.ofMinutes(10)) > 0)
            throw new IllegalArgumentException("deadline must be in (0, 10m]");
    }
    public static SubmitOptions scoped(ScopeKey scope) { return new SubmitOptions(Objects.requireNonNull(scope), false, Duration.ofSeconds(30)); }
    public static SubmitOptions scoped(ScopeKey scope, Duration deadline) { return new SubmitOptions(Objects.requireNonNull(scope), false, deadline); }
    /** Unknown tenant/principal/routing/consistency: never batches. */
    public static SubmitOptions unknownScope() { return new SubmitOptions(null, false, Duration.ofSeconds(30)); }
    /** Caller-managed transaction present: never batches, never propagates the transaction. */
    public SubmitOptions withCallerTransaction() { return new SubmitOptions(scope, true, deadline); }
}
