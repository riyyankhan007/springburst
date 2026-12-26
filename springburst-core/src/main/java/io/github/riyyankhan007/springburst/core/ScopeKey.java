package io.github.riyyankhan007.springburst.core;
import java.util.Objects;
/**
 * Immutable compatibility scope. All components must be known; unknown context must use
 * {@link SubmitOptions#unknownScope()} and will bypass batching. Values are trusted,
 * application-supplied fingerprints/identifiers — never raw credentials. They are never
 * exported in metrics or logs.
 */
public record ScopeKey(String tenant, String principal, String routing, String consistency) {
    public ScopeKey {
        tenant = require(tenant, "tenant"); principal = require(principal, "principal");
        routing = require(routing, "routing"); consistency = require(consistency, "consistency");
    }
    private static String require(String v, String n) {
        Objects.requireNonNull(v, n);
        if (v.isBlank() || v.length() > 256) throw new IllegalArgumentException(n + " must be non-blank and <=256 chars");
        return v;
    }
    public static ScopeKey of(String tenant, String principal, String routing, String consistency) {
        return new ScopeKey(tenant, principal, routing, consistency);
    }
    /** Explicitly public operation: developer declares all callers share authorization semantics. */
    public static ScopeKey publicRead(String routing, String consistency) {
        return new ScopeKey("public", "public", routing, consistency);
    }
}
