# SpringBurst Constitution
**Revision:** 1.0 | **Status:** Foundational source of truth | **Date:** 2026-12-26
**Repository:** https://github.com/riyyankhan007/springburst
**Founder and release authority:** Riyyan Khan (riyyankhan007)

## 1. Authority and mission

SB-001. SpringBurst is an independent, open-source, lightweight Java/Spring Boot workload optimization library. Its purpose is to eliminate avoidable database and downstream service calls by grouping explicitly compatible concurrent read operations into efficient bulk operations, and to expose measurable optimization opportunities before activation.

SB-002. This document is normative. MUST, MUST NOT, REQUIRED and SHALL describe mandatory requirements; SHOULD describes a recommendation requiring a documented reason for departure; MAY describes a permitted option. AGENTS.md, issues, implementation decisions, examples and benchmarks must conform to this document. A design document or agent cannot weaken any requirement. Only the founder may approve a numbered, reviewed amendment with a rationale, impact analysis and migration plan. An inability to satisfy a requirement is a blocker, not permission to remove it.

SB-003. Correctness, confidentiality, authorization and application semantics take priority over call reduction, throughput, latency, convenience and release dates, in that order. Do not claim mathematical perfection or absence of defects based on passing tests. Prove defined invariants and disclose residual risk. No release based solely on a green CI badge or a demonstration.

SB-004. Project development budget is INR 0. Use free local execution, existing authorized machines, open-source tooling and free CI capacity. No paid provider, cloud deployment, subscription, purchase, production credentials or external telemetry is required or authorized. Do not publish packages, create release tags, enable paid services or incur charges without separate explicit founder authorization. No code from private employers, clients or user workloads may be used without written permission.

## 2. Product boundaries

SB-010. SpringBurst MUST support the following:
- DISCOVER: observe eligible invocation patterns, estimate the potential batching gain without replacing execution, explain why operations are eligible or ineligible.
- BATCH: collect compatible reads with different keys within a bounded window and dispatch an explicitly configured bulk handler.
- DEDUPLICATE: combine identical in-flight keys only when all compatibility constraints hold; independently deliver results to callers.
- ADAPT: tune batching within configured bounds using observed traffic, queue wait, downstream latency, batch fullness, deadlines and saturation; bypass when batching is not advantageous or safe.
- PROTECT: preserve result mapping, context isolation, deadlines, cancellation, capacity bounds, failure semantics and graceful shutdown.

SB-011. SpringBurst is NOT a cache, ORM, SQL rewriter, message broker, distributed transaction manager, persistent queue, general resilience framework or universal accelerator. It MUST NOT retain completed values as a cache, require external infrastructure, silently combine arbitrary calls, or claim global cross-instance batching. Default unit of optimization is one JVM/application instance. No Redis, Kafka, external service, database schema, SaaS, background network connection or license check is required for operation.

SB-012. v0.1 supports explicitly declared, deterministic-for-the-relevant-read-snapshot, side-effect-free keyed read operations where an application supplies an equivalent bulk implementation. It may execute an individual read that is naturally authorized by the caller. Excluded: writes, locks, mutations, non-idempotent effects, streaming responses, arbitrary dynamic query rewriting, transaction-bound reads, read-your-own-writes guarantees, cross-process coordination, distributed exactly-once guarantees and automatic authorization inference. No attempt to batch requests merely because SQL strings look similar.

SB-013. A batch may contain different keys, not different operation contracts. Bulk execution may change read timing and snapshot semantics; the application MUST explicitly accept its consistency contract. Never present batching as transparent for operations requiring individual transaction snapshots or strict read-after-write semantics. Applications must authorize reads and declare equivalent bulk behavior; library tests cannot certify arbitrary business logic.

## 3. Technology, structure and compatibility

SB-020. Primary language Java 21, Maven multi-module build, reproducible Maven Wrapper, Java compiler release 21. Use JDK concurrency primitives, monotonic time, CompletableFuture/CompletionStage and optional virtual-thread executors for blocking I/O. No mandatory third-party runtime dependencies in the core, no JNI, no native binary, no bytecode agent and no mandatory reflection in the core. Tests may use approved free dependencies. Spring-specific code belongs outside core.

SB-021. Required module boundaries (artifact naming may be refined before implementation; no published group ID until ownership verified):
- springburst-core: API, coordinator, queue, compatibility keys, state machine, deduplication, dispatch, bounded scheduling, policy and observations. JDK only.
- springburst-spring: Spring adapter, annotation/configuration validation, proxy/context handling and lifecycle; no Boot versions in the core.
- springburst-spring-boot-autoconfigure and springburst-spring-boot-starter: conditional opt-in configuration and documented properties; keep Boot 3.x/4.x compatibility isolated where necessary. Do not force a specific Boot BOM or overwrite consumer configuration.
- springburst-observability: optional Micrometer/Actuator integration, no dependency in core.
- springburst-examples: real consumer applications with Spring Data JPA, JDBC, RestClient and WebClient bulk read examples. Adapters must not require JPA, JDBC, MVC or Reactor when unused. WebClient asynchronous usage must never block an event-loop thread; generic WebFlux interception is out of v0.1 unless proven independently and founder-approved.
- springburst-benchmarks: JMH, integration load harnesses, baselines, raw evidence; never a runtime dependency.
- Optional testing/diagnostic utilities must remain separate from production artifacts.

SB-022. Support declared compatible Spring Boot 3.x and 4.x minor lines on Java 21 and verify Java 25 as an additional LTS runtime. Select actual current supported minor versions from official Spring documentation; pin exact matrix versions and dependency locks in evidence. Do not claim support for all minors or Java versions that are not tested. Test Linux, Windows, macOS using free available runners. If runner access is blocked, status is BLOCKED, not PASS. No preview Java features for the public v0.1 API.

SB-023. Public API must be small, typed and documented. No unchecked casts in the hot routing path, unsafe memory tricks, unbounded thread creation or global mutable singleton coordination across applications. Keep Spring annotations thin; the core must be consumable independently. SemVer; first release planned 0.1.0, no published artifacts before release authorization. Proposed license Apache-2.0; add standard LICENSE, appropriate notices and compatible dependency licenses prior to release. Provisional namespace may use io.github.riyyankhan007 only after verifying ownership and publishing eligibility.

## 4. Canonical execution model

SB-030. Required logical flow:

    Request
      -> explicit registration / annotation
      -> validate mode, eligibility, key, scope, deadline and consistency
      -> OFF / OBSERVE / ineligible: original individual read
      -> ACTIVE: bounded admission and compatible in-flight deduplication
      -> per-operation + scope queue
      -> flush by size, age or deadline
      -> explicitly provided bulk handler
      -> validate result correspondence and per-key outcome
      -> complete each individual caller at most once
      -> remove all completed state and record safe aggregate metrics

SB-031. Library modes:
- OFF (default): original behavior, no queued work, no background batching resources; disable via a documented property/kill switch. Annotation alone must not enable optimization.
- OBSERVE: execute every request on the original path, no bulk calls or extra database reads; bounded metadata for estimates, no raw keys, inputs, results or secrets in exported observations. Clearly label estimates, assumptions and sample size. Observation must not silently fallback into ACTIVE.
- ACTIVE: explicit configuration per operation and global opt-in. Only eligible reads are admitted. Kill switch is effective for new submissions immediately; admitted work follows a documented bounded drain/cancel policy; no duplicate execution caused by switching modes.

SB-032. Provide an idiomatic typed core registration contract: individual handler, bulk handler, key type, immutable compatibility/scope key, explicit eligibility policy, deadline, batch policy and per-key result (success, not-found, failure). Illustrative Spring surface: @BurstRead(batchMethod = "findProductsByIds") on a CompletableFuture<ProductDto> read method with a declared bulk handler accepting unique IDs and returning typed keyed outcomes. Annotation/API spelling is a design proposal; behavior is mandatory. Prefer separately injected handler beans and startup validation of method compatibility over magic or private/self-invoked interception. Original code path must execute correctly with starter absent or OFF. Do not make @BurstRead method bodies return meaningless null placeholders.

SB-033. Startup validation MUST detect ambiguous/missing handlers, unsupported signatures and inconsistent policy/scope declarations. Invalid configuration fails fast with actionable diagnostics when activation is requested. Document proxy and self-invocation constraints; do not claim interception of calls that Spring AOP cannot intercept. Test advice ordering with security, transactions and async proxies. Programmatic API must be available for cases that cannot safely be annotated. Support request handling with asynchronous futures; any synchronous facade must be explicitly blocking and must not run on nonblocking event-loop threads or while holding caller transaction resources.

## 5. Correctness and isolation

SB-040. Compatibility is explicit. A batch key MUST include operation identity and version, application/registry identity, declared tenant/security/authorization scope, data source/routing identity, consistency policy, and all non-varying arguments that affect the result. Capture immutable, trusted context at submission, before thread hops. No unchecked concatenation-based key collisions; equality and hashing must be stable and tested. Keys must not be mutable references.

SB-041. Deny batching if tenant, principal, authorization context, routing identity, transaction state, consistency or key equivalence is unknown or cannot be proven compatible. Default is to isolate by security identity and effective permissions; explicitly public operations can share only with developer-declared authorization semantics. A shared tenant alone is insufficient to prove equivalent permission. A bulk handler must enforce the same row-level and per-key authorization as individual reads, including missing and unauthorized outcomes. Never borrow another request's credentials. Never bypass security checks because a key is already in flight. Context must not leak into reused worker threads or logs.

SB-042. Do not hold or propagate caller-managed transactions across the batching queue. Caller transaction presence, synchronization/resources or an unsupported transaction context must cause safe direct execution, not batching. A bulk handler may use its own explicitly scoped, read-only transaction and fully materialize immutable DTOs before completing callers. Never share a JPA EntityManager, managed entity, lazy proxy, database connection or mutable result between callers without a proven equivalent independent value contract. Do not automatically suspend or alter caller transactions. Prohibit batching lock-taking queries, read-your-own-writes and write operations. JPA and JDBC integration tests MUST prove transaction isolation and direct fallback behavior.

SB-043. One original invocation produces one terminal caller outcome. Keyed mapping, never row-order/position guessing. Duplicate input keys may be sent once; preserve each caller's independent future and deadline. No incorrect result for missing, duplicate, unexpected or malformed output keys. Explicit not-found is distinct from null, unauthorized and failed. Honor the original declared absence/error semantics. Fail closed for mapping violations, never silently return a default value. Reject unknown/duplicate keys as protocol failures; missing keys require an explicit absence policy matching the individual read. Retain no dedup entries after completion/cancellation; same key arriving after terminal cleanup starts fresh work.

SB-044. Lifecycle and state machine MUST be linearizable at admission/dispatch ownership boundaries. A single admitted batch executes once; a canceled/timed-out waiter is terminal once. One waiter's cancellation MUST NOT cancel unrelated live waiters. All canceled before dispatch may be removed without an I/O call. Cancellation after dispatch cannot guarantee interruption of an external operation; report accurately and discard late results. Define reconciliation of submission/dispatch/timeout/close races and use deterministic tests with controllable time and synchronization. No unresolved futures, deadlocks, lost wakeups or duplicate callback execution during normal operation.

SB-045. Downstream failure semantics: preserve individual or per-key failures; distinguish full-batch failure and partial failure; no implicit retries, speculative fanout or unbounded fallback on a failed/ambiguous batch. Direct fallback may occur only before bulk initiation and only when original operation is safe, allowed by configuration/deadline and separately capacity-controlled. Never retry a partially executed operation solely because a timeout was observed. Default overload behavior is documented bounded rejection (exceptional completion); optional capacity-limited direct bypass must not worsen downstream overload. No hidden request shedding or successful-looking empty response.

## 6. Performance, resource limits and adaptation

SB-050. Every queue and other state MUST have finite validated limits globally and per operation/scope: maximum pending invocations, unique keys, active scopes, batch size, in-flight batches, waiters per key, executor work and observation state. Bound retained payload sizes via documented input contracts and controlled reference retention; a malicious high-cardinality scope/key stream must not cause unbounded memory retention. Avoid proportional scheduler/thread creation per key or caller. Idle queues/scope entries must be removed safely. All defaults and maximums documented. Suggested initial defaults: max batch size 64 unique keys, maximum intentional batching wait 2 ms, global pending 4096, bounded active scopes/execution concurrency; validate and tune with evidence without increasing scope or safety limits silently.

SB-051. Use monotonic timestamps for age and deadlines. Dispatch when max size, oldest eligible age or valid earliest deadline requires it. Queueing window is an intentional wait upper bound, not a hard real-time OS guarantee; scheduling delays must be measured and reported. Never intentionally queue past a known deadline; expire requests that cannot execute within their contract. Distinguish end-to-end latency, queue latency, scheduler drift, core overhead and downstream I/O. No busy-spin loop, per-invocation timer/executor creation, unbounded queue, common-pool blocking database I/O, or permanent thread per scope.

SB-052. Adaptation must be bounded, deterministic under equivalent observations, explainable, disableable and stable. Use a fixed policy baseline plus conservative adaptive policy; apply smoothing, minimum samples, hysteresis/cooldown and bounded changes. At low traffic bypass when expected batching benefit cannot justify wait. At high traffic increase effective batch size only within configured deadlines/backend capacity. At overload reduce concurrency or reject, never create unlimited fallback traffic. Honor externally set constraints and use safe baseline/bypass on missing or invalid measurements. Report specific decisions and reasons; no ML model, remote control or hidden optimization.

SB-053. Shutdown: stop admission, finish or drain admitted operations within configured deadline, terminally complete remaining waiters, close owned resources, never shut down user-owned executors. Test disable and application shutdown during queue/dispatch/completion, multiple application contexts and repeated startup/close. Failures cannot leave worker threads or pending state alive indefinitely.

SB-054. Objective engineering acceptance targets:
- Core distributable uncompressed JAR artifact file strictly less than 250,000 bytes (250 decimal KB); report other module sizes and incremental runtime dependency footprint separately.
- Core runtime dependencies: zero external libraries.
- p95 incremental core submission/routing overhead below 0.1 ms on a predeclared reference host/workload. Exclude intentional batch wait and backend I/O from this isolated metric only; also report total overhead, end-to-end p50/p95/p99, worst queue age and timeout/rejection rate. Report no-op OFF cost separately and compare to uninstrumented baseline.
- At least 70% fewer actual downstream calls on one pre-registered representative high-concurrency eligible workload, with identical successful request semantics, no hidden dropped work, and latency within a predeclared budget. 95% is an aspirational upper example, not a general guarantee. Also show low-load, mixed, burst, multi-tenant and adverse cases where optimization may not help; no target may be attained by artificial duplicate inflation or excessive queue delays.
- Under overload demonstrate finite bounds, graceful rejection and recovery; compare peak/steady heap, allocations, GC, thread counts and CPU against baseline and dependencies. No increasing retained queue or waiter state after drain.
- Default OFF and observe-only paths must never execute bulk handlers. For exact same compatible request, no completed-value cache.
These targets must be measured, not asserted from theoretical arithmetic.

## 7. Observability and developer experience

SB-060. Micrometer/Actuator integration optional and secure by default, bound cardinality of every metric and diagnostic. Suggested counters: submitted, eligible, bypassed with reason, admitted, deduplicated, dispatched batches, unique keys, original calls, bulk calls, succeeded, failed, expired, rejected, canceled, protocol errors. Histograms for actual batch size and queue/dispatch/end-to-end latency; gauges for bounded pending/in-flight/scopes. Counters must reconcile over a documented measurement interval and include retry/fallback/failed calls.

SB-061. Actual backend call reduction = 1 - (actual total original + bulk + fallback/retry downstream calls)/(actual downstream calls of equivalent baseline). Count downstream calls at the actual SQL/HTTP measurement point, not merely Java method invocations. Disclose when a bulk operation performs more than one SQL/HTTP call. Compare equal request sets, correct outcomes, deadlines and successful throughput; report failed/rejected/canceled requests separately. Observe-mode potential reduction is estimated, never presented as actual. No raw keys, identifiers, auth headers, request payloads, credentials or sensitive results in metrics, logs, exported traces, errors or diagnostic snapshots. No telemetry export unless host app explicitly configures its own exporter and scope.

SB-062. Document setup in minimal Maven examples, properties/defaults, startup validation, OFF/OBSERVE/ACTIVE, supported operation shape, tenant partitioning, context limitations, transaction rules, missing/error semantics, timeout/fallback, overload, shutdown, testing, troubleshooting, benchmark interpretation and removal. Provide actual consumer apps that work without source-tree internals. Do not claim one annotation can invent the bulk SQL/API, or change a backend that has no equivalent bulk capability.

## 8. Verification, security and evidence

SB-070. All implementation requirements MUST map to independently reproducible tests in docs/requirements-matrix.md. Use PASS, FAIL, BLOCKED, NOT_RUN only; undocumented/partial/synthetic-only evidence never passes a gate requiring real integration. Record exact clean commit, build/toolchain versions, dependency graph, checksums, commands, hardware/OS, seed, raw outputs, limitations and all failure/skip counts. Evidence generated on dirty trees may guide development only; it cannot authorize release. Do not edit generated result files to improve status. Do not turn off assertions, suppress warnings, lower workloads or redefine denominators to pass targets.

SB-071. Mandatory test layers:
- Unit: registration, key equality, mapping, policy bounds, overflow/deadline validation, cancellation and every transition; monotonic fake clock and controllable dispatcher.
- Concurrency: repeated controlled races, randomized seeded stress, adversarial concurrent enqueue/flush/cancel/close/re-register; assert outcomes, per-key authorization, queue limits and resource reclamation. At least 1, 8 and 32 submitter workers; disclose seeds, repeats and nondeterministic limitations. Include high-cardinality scope churn, extreme inputs, scheduler delays, executor rejection, zero/oversized deadlines, duplicate/missing/unexpected keys and partial/all errors. No sleeps as proof of correctness.
- Real integration: PostgreSQL with actual JDBC and JPA queries, Spring MVC HTTP endpoint, authorized local test downstream server for explicit bulk RestClient/WebClient handlers, compare actual responses/exceptions and actual SQL/HTTP calls. Exercise tenant separation, per-principal authorization, data source routing, row-level rules, request context propagation, caller transaction bypass, immutable DTO boundaries, shutdown and disabled mode. No mocked DB as sole correctness proof. Use Docker/Testcontainers or documented local PostgreSQL with free environment; lack of one means BLOCKED.
- Compatibility: clean independent consumer builds using installed Maven artifacts (not reactor-only), Boot 3 and 4 declared versions, Java 21/25, supported operating systems, optional modules absent/present, dependency resolution and no leaked test dependencies.
- Security: threat model, tests for unauthorized data sharing and context reuse, secret scanning, dependency/license vulnerability audit, malicious input/capacity abuse, risk review; no unresolved critical/high vulnerabilities or security/integrity defects and no unknown scans represented as passed.
- Performance: JMH microbenchmarks with forks, warmup, repetitions, allocation stats and environment; real local end-to-end HTTP+PostgreSQL load benchmarks with actual network/SQL call accounting. Run at different arrival rates and concurrency, fixed/adaptive modes, fresh randomized keys, repeat-heavy/mixed keys, different tenant shares, variable downstream latency, errors, low load, spike and recovery. Include sustained load and at least 1-hour bounded soak with memory/state sampling; report if host resource limits prevent it. Separate harness overhead and measurement uncertainty. A short synthetic in-memory benchmark is supplementary only.

SB-072. Fair baselines: individual Spring Boot + optimized JPA/JDBC; manually written correct fixed-window batcher; appropriate public Java DataLoader and request-batcher implementations; same-key in-flight dedup-only/cache baseline when relevant; fixed-policy SpringBurst versus adaptive. Use equivalent isolation, timeout, queue limit, result correctness and instrumentation. Hystrix historically supported global request collapsing and annotation integration but is maintenance mode; evaluate as historical baseline where compatible or explicitly document why not. GraphQL DataLoader and Hibernate session batch fetching solve related but distinct scopes. Review licenses and current maintenance before using competitors. Do not claim novelty, automatic superiority or specific speed gains without evidence. Record comparator versions, configuration, code, test procedure and cases in which a competitor wins.

SB-073. Pre-register benchmarks (workload, key distributions, batch policy, baseline, reference host, success criteria, latency budget, measurement boundaries) before running and tuning; hold back independent workloads; disclose all runs and tuning. Build a realistic high-volume public/licensed dataset or independently reproducible consumer workload with actual PostgreSQL and service I/O; generated records are acceptable for engineering performance if clearly labeled as synthetic data with real I/O, but not proof of production savings or demand. Provide at least one representative real public licensed data workload where feasible; if none available explicitly label evidence and market claims as unverified. No paid cloud or user private data required.

## 9. Release gates (all required)

Each gate is PASS only with exact candidate evidence. Single failure, blocker, unrun gate, stale artifact, dirty tree, wrong version or unresolved defect in released scope prevents publication. Maintain evidence/release-gates.json and a human-readable release-readiness report; derive overall GO/NO-GO mechanically.

| Gate | Mandatory acceptance |
| --- | --- |
| RG-01 Functional correctness | Core, Spring integration, differential behavior and protocol tests; zero observed wrong result, unauthorized read, duplicate terminal outcome or unexplained dropped work; all tests in released scope pass. |
| RG-02 Java quality | Reproducible Maven verify; formatting, static analysis, dependency boundaries and API compatibility checks; all applicable lint/test checks pass. |
| RG-03 Actual call reduction | SB-054 and SB-061: >=70% actual downstream call reduction on one pre-registered representative eligible workload, with correct results, all accounting and latency budget satisfied; independent fair baseline results disclosed. |
| RG-04 Latency | p95 incremental core routing <0.1 ms on declared reference host; full end-to-end latency, queue and deadline evidence at low/normal/high load, predeclared budgets met. |
| RG-05 Size and dependencies | Core JAR <250,000 bytes and zero external runtime dependencies; modules and full incremental footprint reported. |
| RG-06 Resource and concurrency | Finite enforced bounds, adversarial concurrency, soak, recovery, drain and shutdown evidence; no unresolved correctness or leak defect. |
| RG-07 Compatibility | Clean Maven consumer installation and documented Boot/JDK/platform matrix passed; no source-tree only proof. |
| RG-08 Security and privacy | Threat model, isolation tests, secret/dependency/license scans, remediation and independent security review; no unresolved in-scope security defects. |
| RG-09 Documentation/DX | README, examples, API/configuration docs, architecture, performance limitations, migration/deactivation, requirements matrix and reproducibility verified by a fresh consumer. |
| RG-10 Independent review | Reviewer not author of candidate verifies code, defects, benchmark fairness and evidence; all blocking/in-scope defects closed; reviewer identity, candidate SHA, findings and verdict recorded. |
| RG-11 Release authority | Verify namespace ownership, package license/metadata, checksums, exact commit/artifact identity and explicit founder approval for publication. Nothing published without this gate. |

## 10. Delivery and governance

SB-080. Implement in reviewable increments, not as placeholders or fake passes. Milestones: architecture/ADR and threat model; bounded typed core plus deterministic tests; Spring adapter and real consumers; diagnostics and adaptive policy; security/concurrency/benchmarks; independent review and candidate. Agents may parallelize independent changes without changing the constitution. Keep a defect register with IDs, severity, evidence, owner, status, fix SHA and regression tests. Document engineering decisions in docs/adr/; define precise contracts before coding, not after benchmark results.

SB-081. Agent branches only (e.g. muse/sb-core); use pull requests with exact candidate SHA, changes, tests, evidence, blockers and remaining risks. Do not force-push main, delete others' work, merge your own release candidate, bypass checks, or alter permissions/branch protections without founder authorization. Provide truthful status; if no credentials, platform, license or tools, report blocker and next smallest free action. Establish CI without secrets wherever possible; use least privilege and pin action/dependency versions. Do not auto-publish on pushes or tags.

SB-082. Required repo outputs before release: executable source, Maven Wrapper, LICENSE/NOTICE, README, CHANGELOG, CONTRIBUTING, SECURITY, architecture diagram and ADRs, threat model, requirements matrix, defect register, independent review, test/benchmark harnesses, raw machine-readable evidence and release readiness report. AGENTS.md and this constitution remain the authoritative foundation. Initial repository creation intentionally contains only these two documents; implementation belongs to Muse and reviewed contributors.

## 11. Honest positioning and prior art

SpringBurst's proposed differentiation is Spring-first explicit bulk read contracts, safe cross-request context isolation, bounded adaptive dispatch, dry-run diagnostics and a small JDK-only core. These are hypotheses to prove, not claims of exclusive invention. Prior art to investigate using official sources:
- Netflix Hystrix request collapsing (including global scope and annotation integration): https://github.com/Netflix/Hystrix/wiki/How-To-Use and https://github.com/Netflix/Hystrix
- Request Batcher: https://github.com/opwvhk/request-batcher
- Java DataLoader: https://github.com/graphql-java/java-dataloader
- Spring GraphQL batch loading: https://docs.spring.io/spring-graphql/reference/request-execution.html
- Hibernate batch fetching: https://docs.hibernate.org/stable/orm/javadocs/org/hibernate/annotations/BatchSize.html
- Spring proxy transaction constraints: https://docs.spring.io/spring-framework/reference/data-access/transaction/declarative/annotations.html
- Spring Boot observability: https://docs.spring.io/spring-boot/reference/actuator/observability.html

**Final rule:** Never sacrifice correctness, security or honest evidence to make SpringBurst look faster. If batching is not safe or useful, do not batch. If evidence is incomplete, do not release.
