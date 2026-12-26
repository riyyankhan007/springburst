package io.github.riyyankhan007.springburst.core;
import java.util.Objects;
/** Per-key bulk outcome. Not-found, unauthorized and failure are distinct. */
public sealed interface Outcome<V> {
    record Found<V>(V value) implements Outcome<V> { public Found { Objects.requireNonNull(value, "value"); } }
    record NotFound<V>() implements Outcome<V> {}
    record Unauthorized<V>() implements Outcome<V> {}
    record Failed<V>(Throwable error) implements Outcome<V> { public Failed { Objects.requireNonNull(error, "error"); } }
    static <V> Outcome<V> found(V v) { return new Found<>(v); }
    static <V> Outcome<V> notFound() { return new NotFound<>(); }
    static <V> Outcome<V> unauthorized() { return new Unauthorized<>(); }
    static <V> Outcome<V> failed(Throwable e) { return new Failed<>(e); }
}
