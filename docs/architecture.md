# SpringBurst architecture (SB-01 core increment)

Modules planned per SB-021; this increment delivers `springburst-core` only (JDK-only, zero runtime deps). Spring/Boot/observability/examples/benchmarks are subsequent increments — NOT_RUN, not claimed.

## State machine
OFF/OBSERVE/ineligible -> individual handler. ACTIVE + known scope + no caller transaction -> bounded admission -> in-flight dedup (same operation+scope+key) -> per-(operation,scope) queue -> flush on size or maxWait -> bulk handler once -> validate keys (unexpected = protocol failure for the batch; missing = explicit not-found policy or protocol failure) -> complete each waiter once -> remove all state. No completed-value retention.

## Concurrency
Single lock guards admission/queue/dedup state (linearizable admission); bulk handlers run outside the lock; one daemon scheduler thread total, no thread-per-scope; deadlines are monotonic (`System.nanoTime`), checked at dispatch; cancellation of one waiter never cancels others; all-cancelled batches make no bulk call. Close stops admission, terminally completes queued waiters, shuts down the owned scheduler only.

## Context/security
ScopeKey (tenant, principal fingerprint, routing, consistency) is immutable and captured at submission. Unknown scope or caller transaction bypasses. Metrics/logs carry aggregates only — no keys/scopes/payloads.

## Defaults/limits
maxBatchSize 64, maxWait 2ms, maxPending 4096, maxScopes 1024/op, maxInFlightBatches 64, maxWaitersPerKey 1024; all validated finite (see Policy). Adaptive policy is a pure bounded function (low-traffic bypass after >=20 batches averaging <1.5), off by default.

## Measurement plan (pre-registered, not yet run)
Representative workload, baselines (individual, manual fixed-window, DataLoader/request-batcher, dedup-only), PostgreSQL+HTTP integration, JMH, soak: see requirements matrix. Synthetic in-memory numbers are supplementary only and never RG-03 evidence.
