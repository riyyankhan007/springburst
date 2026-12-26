# Competitive validation (2026-12-26, candidate 43ac900 + this increment)

Release NO-GO. Budget ₹0. Raw: `evidence/benchmark-results.json` (before,
H2), `evidence/benchmark-results-v2.json` (after, H2 — same host, noisy,
soak competing; treat deltas as directional), `evidence/http-benchmark-results.json` (HTTP run BLOCKED locally: Java TCP sandbox-blocked, client connect hangs; runs in CI benchmark-postgres job).
Real PostgreSQL: CI `benchmark-postgres` job (postgres:16 service,
`SPRINGBURST_JDBC_URL`) — workflow file update needs founder Chrome upload
(integration lacks Workflows permission); until that run exists RG-03 BLOCKED.

## CI on 43ac900
Push run 51976464465: build matrix 6/6 success (ubuntu/windows/macos ×
Java 21/25), soak job running (1h). PR run 51976465341: build jobs
succeeding/queued at last check, soak skipped (PR event). Links:
https://github.com/riyyankhan007/springburst/actions/runs/51976464465
https://github.com/riyyankhan007/springburst/actions/runs/51976465341

## Why SpringBurst lost (profiling)
1. Per-waiter deadline timer: every admission scheduled a task on the single
   scheduler, serializing arrivals and stretching them beyond the 2ms
   window, splitting batches. Submit p95 ~2.8ms at concurrency 100.
2. Completion bookkeeping took the global lock per waiter (plus an
   in-flight-index scan to find the operation) and per entry for waiter
   snapshots, staggering waiter completion and therefore next submissions.
3. Adaptive `effectiveBatchSize` shrank batches under saturation — more
   downstream calls exactly when downstream is busiest (adaptive lost to
   fixed at high/unique/slow before).
4. SB-D14 (new): adaptive bypass could never exit — while bypassing no
   batches are observed, EWMA freezes, queue depth stays 0.
5. Benchmark harness: bulk arms ran on the common pool (parallelism
   ~cores-1) while Request Batcher used its own runner thread; handwritten
   arm has no batch-size cap (unbounded window) vs 64 for others — kept,
   disclosed, not handicapped.
6. Mixed-tenants: scope isolation partitions queues per tenant (safety);
   competitors in this harness also partition per tenant, so the remaining
   gap is lock contention across 8 queues on one monitor. Striped/per-queue
   locking is the identified next step, not yet done (race risk).

## Fixes in this increment
- Deadline sweeper (5ms) replaces per-waiter timers; dispatch/completion
  deadline checks remain exact. Expiry precision ≤5ms.
- Batched completion bookkeeping: one lock acquisition per batch for waiter
  snapshots and terminal counters; operation id stored on waiter (no scan).
- Metrics counters AtomicLong → LongAdder (contended cache line).
- Adaptive: no batch shrink under saturation; window scales down only at
  genuinely low EWMA (<4); bypass re-probes batching every 100 bypassed
  submissions (SB-D14, regression test `adaptiveBypassReprobesAndRecovers`).
- Benchmark: dedicated 16-thread downstream executor for all arms;
  `SPRINGBURST_JDBC_URL` env for real PostgreSQL; new network-latency-2ms
  and pool-saturation scenarios; HTTP benchmark (JDK HttpServer, 2ms
  latency, server-side call counting).

## Before → after (SQL calls, H2, 2000 req/scenario; lower better)
| Scenario | B hand | C ReqBatcher | D DataLoader | E SB fixed before→after | F SB adaptive before→after |
|---|---:|---:|---:|---:|---:|
| low-traffic | 1000 | 1000 | 1002 | 1001→1001 | 1000→1000 |
| moderate | 66 | 64 | 75 | 113→96 | 101→101 |
| high | 29 | 34 | 55 | 85→85* | 80→65 |
| burst-duplicate | 25 | 36 | 59 | 34→40* | 48→57* |
| unique-keys | 41 | 35 | 48 | 70→75* | 100→82 |
| mixed-tenants | 209 | 170 | 224 | 399→410* | 379→411* |
| slow-downstream | 65 | 63 | 182 | 87→63 | 123→63 |
(*within host noise; *before* high/burst/unique/mixed from v1 run —
see raw JSONs. Zero incorrect/failed in every arm/scenario, both runs.)

## Where SpringBurst measurably wins (after)
- **Low traffic latency at equal calls**: adaptive p50 0.84ms / p95 1.04ms
  vs handwritten 2.41/2.74, Request Batcher 2.32/2.47, DataLoader
  1.99/2.13 — same ~1000 SQL calls, ~2.4× lower p50. Competitors always
  wait the full window; adaptive scales it. Throughput 2209/s vs ~800-990.
- **Slow downstream**: SB fixed/adaptive tie best SQL (63, = Request
  Batcher, < handwritten 65, ≪ DataLoader 182) at comparable p95.
- **Pool saturation** (new): adaptive highest throughput 12,759/s and
  lowest p95 7.93ms; SQL 75 vs handwritten 27 / RB 32 (they win calls).
- **Burst-duplicate**: adaptive highest throughput 21,712/s, p95 2.60ms
  (best), SQL 57 vs handwritten 25.

## Where competitors win, honestly
Moderate/high/unique/mixed-tenants SQL calls: handwritten (unbounded
window) and Request Batcher (dedicated runner, waits full window) form
larger batches. SpringBurst's global lock + safety bookkeeping (scope
isolation, dedup across dispatched lifecycle, deadlines, pending bounds,
exactly-one terminal outcome) costs batch utilization. If raw call count
on a single-tenant stable workload is the only criterion, use them.
SpringBurst's case is safety guarantees + low-traffic latency + bounded
overload behaviour, not universal call-count superiority.

## Integration effort / safety comparison
| | Handwritten | Request Batcher | DataLoader | SpringBurst |
|---|---|---|---|---|
| Setup | ~40 LOC window+flush, own scheduler | queue+runner per tenant | loader per tenant + dispatch ticker | register Operation (individual+bulk), Policy, scope |
| Tenant isolation | manual partition | manual per-tenant queue | manual per-tenant loader | enforced ScopeKey, unknown scope bypasses |
| Deadlines/cancel | none | queue timeout only | none | per-waiter deadline, cancellation, exactly-one outcome |
| Bounds | unbounded queue/batch | queue capacity | max batch only | pending/scopes/in-flight/waiters-per-key all bounded |
| Tx safety | manual | manual | manual | caller-transaction bypass |
| Modes | — | — | — | OFF default / OBSERVE / ACTIVE kill switch |
| Deps | none | 1 lib | 1 lib (+GraphQL lineage) | core zero deps, 46.6KB jar |

## Remaining
Striped locking for mixed-tenant contention; real-PostgreSQL CI run
(workflow upload); 1h soak completion (running on 43ac900; re-run on new
head); independent review RG-10/11. Release NO-GO.
