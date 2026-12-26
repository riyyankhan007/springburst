package io.github.riyyankhan007.springburst.spring;
import io.github.riyyankhan007.springburst.core.ScopeKey;
import java.util.Optional;
/** Supplies immutable compatibility scope captured before any thread hop.
 * Empty = unknown context = never batches. Never return raw credentials. */
@FunctionalInterface
public interface ScopeResolver { Optional<ScopeKey> resolve(String operationId); }
