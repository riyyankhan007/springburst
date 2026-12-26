package io.github.riyyankhan007.springburst.examples.catalogue;
/** Immutable DTO materialized inside the bulk handler's own read transaction. */
public record ProductDto(Long id, String tenant, String name, long priceCents) {}
