package io.github.riyyankhan007.springburst.core;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * Explicitly declared side-effect-free keyed read with an equivalent bulk handler.
 * The application owns authorization and bulk-snapshot semantics; registering an
 * operation asserts the bulk handler enforces the same per-key authorization and
 * returns immutable, independently-owned values (never shared mutable/JPA entities).
 */
public final class Operation<K, V> {
    final String id;
    final String version;
    final Function<K, CompletionStage<V>> individual;
    final Function<Set<K>, CompletionStage<Map<K, Outcome<V>>>> bulk;
    final Policy policy;

    private Operation(Builder<K, V> b) {
        this.id = b.id; this.version = b.version; this.individual = b.individual; this.bulk = b.bulk; this.policy = b.policy;
    }

    public String id() { return id; }
    public String version() { return version; }
    public Policy policy() { return policy; }

    public static <K, V> Builder<K, V> builder(String id) { return new Builder<>(id); }

    public static final class Builder<K, V> {
        private final String id;
        private String version = "1";
        private Function<K, CompletionStage<V>> individual;
        private Function<Set<K>, CompletionStage<Map<K, Outcome<V>>>> bulk;
        private Policy policy = Policy.defaults();

        private Builder(String id) {
            Objects.requireNonNull(id, "id");
            if (id.isBlank() || id.length() > 256) throw new IllegalArgumentException("id must be non-blank and <=256 chars");
            this.id = id;
        }
        public Builder<K, V> version(String v) {
            Objects.requireNonNull(v, "version");
            if (v.isBlank() || v.length() > 64) throw new IllegalArgumentException("version must be non-blank and <=64 chars");
            this.version = v; return this;
        }
        public Builder<K, V> individual(Function<K, CompletionStage<V>> f) { this.individual = Objects.requireNonNull(f); return this; }
        public Builder<K, V> bulk(Function<Set<K>, CompletionStage<Map<K, Outcome<V>>>> f) { this.bulk = Objects.requireNonNull(f); return this; }
        public Builder<K, V> policy(Policy p) { this.policy = Objects.requireNonNull(p); return this; }
        public Operation<K, V> build() {
            if (individual == null) throw new IllegalStateException("individual handler is required");
            if (bulk == null) throw new IllegalStateException("bulk handler is required");
            return new Operation<>(this);
        }
    }
}
