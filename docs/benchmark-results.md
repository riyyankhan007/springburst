# Benchmark results (local, H2 fallback — RG-03 BLOCKED)
Raw: `evidence/benchmark-results.json`. Pre-registration: `docs/benchmark-preregistration.md`.
Embedded PostgreSQL could not run in this execution environment (Java TCP
blocked by sandbox; Zonky binary needs localhost socket), so H2 in-memory was
used and labelled. This does NOT satisfy RG-03 (real PostgreSQL required).
2000 requests/scenario, identical seeded sequences, SQL counted at JDBC execute.
Zero incorrect/failed in every arm/scenario. Core routing p95 0.0016 ms.

SQL calls (reduction vs individual JDBC):
| Scenario | A individual | B handwritten | C Request Batcher | D DataLoader | E SpringBurst fixed | F adaptive |
|---|---:|---:|---:|---:|---:|---:|
| low-traffic | 2000 | 1001 (50%) | 1002 | 1001 | 1001 (50%) | 1000 (50%) |
| moderate | 2000 | 67 (96.7%) | 63 (96.9%) | 70 | 113 (94.3%) | 101 (95.0%) |
| high | 2000 | 30 (98.5%) | 32 | 48 | 55 (97.2%) | 80 (96.0%) |
| burst-duplicate | 2000 | 30 | 37 | 51 | 34 (98.3%) | 48 |
| unique-keys | 2000 | 27 | 34 | 50 | 70 (96.5%) | 100 |
| mixed-tenants | 2000 | 200 (90%) | 158 (92.1%) | 255 | 399 (80.0%) | 379 (81.0%) |
| slow-downstream | 2000 | 67 | 63 | 190 | 87 (95.7%) | 123 |
Honest read: handwritten/Request Batcher/DataLoader frequently achieve fewer
SQL calls and lower p95 than SpringBurst in this harness; SpringBurst exceeds
70% reduction in every scenario except low-traffic (50%, batching barely
helps and adds ~2ms window latency vs 0.38ms individual p95). Adaptive did
not consistently beat fixed. Competitor config note: Request Batcher arm uses
documented BatchQueue.acquireBatch(2ms) because BatchRunnerFactory's default
5s acquire timeout lingers batches up to 5s in v0.2.
