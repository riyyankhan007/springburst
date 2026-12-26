# AGENTS.md — SpringBurst
**Repository:** riyyankhan007/springburst
**Founder:** Riyyan Khan (riyyankhan007)
**Implementation lead:** Muse (working through reviewable branches and PRs)

## Read first

1. Read SPRINGBURST-CONSTITUTION.md in full before designing, coding, reviewing or testing. It is the controlling requirements document. Do not dilute, reinterpret away or remove its constraints.
2. Read the current git status, branch, commit, README, architecture/ADRs, requirements matrix, defect register, CI and existing implementation before changing anything. The repository initially contains only the constitution and this file.
3. If requirements conflict or a requirement appears impractical, record the issue, evidence and proposed amendment; obtain founder approval before changing the requirement. Continue independent work that is not blocked. No agent can grant itself a release exception.

## Mandate

Build SpringBurst from scratch as a small, production-quality Java 21 workload optimization library, with zero paid expenditure. Implement DISCOVER, BATCH, DEDUPLICATE, ADAPT and PROTECT as specified in the constitution. Core must be pure JDK, no external runtime dependencies; Maven-based, modular, Spring Boot 3/4 compatibility verified. Do not add unrelated features. Do not copy competitors. Research the prior art and use their public APIs fairly in benchmarking.

Start by producing an implementation plan, ADRs, explicit API and state machine, threat model, requirements-to-test matrix and initial defect register. Scaffold the Maven modules, tests and CI, then implement in reviewable increments. No waiting for a separate approval for ordinary in-scope implementation or test work. If a blocker prevents one item, report it and pursue unblocked tasks.

## Mandatory engineering rules

- Default OFF, explicit OBSERVE and ACTIVE; no invisible activation and no extra backend calls in OBSERVE.
- Only application-declared compatible side-effect-free reads. Developers provide an equivalent bulk handler, not magic SQL rewriting.
- Enforce per-operation, application, tenant, identity/permissions, routing and consistency isolation. Unknown context never batches. Protect row authorization and exact result mapping. Do not bypass caller authorization or transactions. Require explicit agreement to compatible bulk snapshot behavior.
- No caller-managed transaction propagation; caller-managed transaction reads bypass. No writes, locks, side effects, arbitrary SQL rewriting or persistent caches. Never share managed JPA entities or mutable results across callers.
- Bounded queues, scopes, threads, waiters, executors and observations. Monotonic clocks, deadlines, per-waiter cancellation, exactly one terminal outcome; no hidden retries or fallback storms. Explicit partial failures and missing-key contracts. Graceful shutdown and no stale in-flight deduplication.
- Fixed and adaptive policies must be independently testable; no busy waiting or global thread-per-scope design. Measure actual query/HTTP counts and end-to-end latency, not only method counts.
- Use actionable diagnostics; no raw keys, credentials, payloads, identity data or results in exported logs/metrics. No mandatory network telemetry.
- Test the artifact as a consumer, not just the source tree. Use real PostgreSQL and local HTTP downstream for integration, deterministic tests for race/deadline behavior, fair baselines and resource soak. Never misrepresent estimates, synthetic-only evidence, skipped tests or modeled calls as real measurements.
- Preserve the constitution's technical targets and all eleven release gates. No benchmark tuning after seeing an independent holdout without reporting it. Do not reduce test scope or change a denominator to obtain PASS.

## Workflow and ownership

- Work on a task branch such as muse/sb-01-architecture. Do not force-push or reset shared branches. Preserve other agents' work. Use small cohesive commits and PRs; do not self-merge or push implementation directly to main. Draft PRs are acceptable.
- Add appropriate tests for every change, especially regressions. Run relevant tests while developing, then run the complete Maven verification and required CI on the exact candidate. Never report CI as green until it actually completes successfully.
- Maintain docs/requirements-matrix.md with constitutional requirement IDs, implementation and test links, and PASS/FAIL/BLOCKED/NOT_RUN status. Maintain docs/defects.md, docs/adr/, docs/threat-model.md and evidence/ with raw machine-readable outputs. Record actual exact SHA, dirty/clean condition, test counts, toolchain and checksums. Candidate evidence must be regenerated on a clean committed tree.
- Report on GitHub via PR descriptions/issues or requested handover messages. Include branch, exact SHA, PR link, implementation status, completed verification, actual metrics, failure/skip counts, blockers, risks and next required action. No invented benchmarks or fabricated confirmation. A local fix is not proven on a candidate until test evidence exists.
- Design for ordinary developers with minimal setup, real runnable examples, conventional Maven dependency management and documented opt-out. Keep core and optional integrations separate. Verify supported version combinations using official docs and actual consumer builds.

## First deliverable

Prepare a comprehensive design package: module and dependency graph, public API and annotation design, request/state sequence diagrams, concurrency and shutdown algorithm, context/security and transaction model, explicit failure semantics, property defaults and upper limits, adaptive policy, measurement plan (pre-registered workloads, comparators, reference host, latency budget) and release requirement traceability. Implement and test the minimal core against those contracts, then progress through Spring integration and performance validation. This is a working mandate, not permission to amend the constitution.

## Definition of done and release authority

A feature is done only when implemented, documented, tested, traced to the constitution and verified on the exact clean candidate with any limitations disclosed. A release is NO-GO until every RG-01 through RG-11 is PASS with correct artifact identity, independent review and explicit founder GO. No paid resources, production access, publishing to Maven Central, GitHub releases/tags, auto-deployment, privilege escalation or changes to branch protection without separate founder authorization.

If something is blocked, report exactly what failed, why, what free remedies were attempted and what decision is required. Do not declare 100% accuracy as a universal guarantee. Correctness and security take precedence over speed; honest evidence takes precedence over deadlines.

**Begin implementation from the constitution.**
