# SpringBurst

Explicit, bounded batching of compatible concurrent read operations for Java 21 / Spring Boot. Default **OFF**. You declare an individual read and an equivalent bulk read; SpringBurst groups compatible in-flight keys (same operation, tenant/security scope, routing and consistency) within a bounded window, deduplicates identical in-flight keys, and maps per-key outcomes back to each caller. It is not a cache, ORM, SQL rewriter or transparent accelerator — see `SPRINGBURST-CONSTITUTION.md`.

Status: core increment (SB-01). Release **NO-GO** until RG-01..RG-11 pass with exact-candidate evidence; nothing published.

## Core usage

```java
try (BurstEngine engine = new BurstEngine(Mode.ACTIVE)) {
  engine.register(Operation.<Long, Product>builder("products.byId")
      .individual(id -> repo.findById(id))                 // CompletionStage<Product>
      .bulk(ids -> repo.findByIds(ids))                    // CompletionStage<Map<Long, Outcome<Product>>>
      .policy(Policy.defaults())
      .build());
  CompletableFuture<Product> f = engine.submit("products.byId", 42L,
      SubmitOptions.scoped(ScopeKey.of("tenant-1", principalFingerprint, "primary-db", "snapshot")));
}
```

Unknown scope or caller-managed transaction => safe direct individual execution, never batching. OBSERVE executes individually and only records aggregate estimates. Kill switch: `engine.setMode(Mode.OFF)` affects new submissions immediately.

Docs: `docs/architecture.md`, `docs/threat-model.md`, `docs/requirements-matrix.md`, `docs/defects.md`, `docs/adr/`.
