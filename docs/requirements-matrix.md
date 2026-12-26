# Requirements matrix (SB-01 increment; PASS only with exact-candidate evidence)
| Req | Status | Evidence |
|---|---|---|
| SB-010 DISCOVER/BATCH/DEDUPE/ADAPT/PROTECT | NOT_RUN | Core implements all five; CI on PR candidate pending |
| SB-011/012/013 boundaries | NOT_RUN | No cache/rewriting; explicit bulk contract in Operation javadoc |
| SB-020 Java21 JDK-only core | NOT_RUN | pom release 21; zero runtime deps in core pom |
| SB-021 modules | BLOCKED | Only core in this increment; spring/boot/observability/examples/benchmarks pending |
| SB-022 Boot3/4, Java25, OS matrix | NOT_RUN | CI matrix Java21/25; Boot consumers pending |
| SB-030/031/032 flow/modes/API | NOT_RUN | BurstEngine + tests |
| SB-033 startup validation | NOT_RUN | Builder/register validation; Spring validation pending |
| SB-040/041 isolation | NOT_RUN | ScopeKey queue/dedup keys; tests |
| SB-042 transactions/JPA | BLOCKED | Caller-tx bypass in core; JPA/JDBC proof pending |
| SB-043 mapping/terminal outcome | NOT_RUN | Outcome types; protocol tests |
| SB-044 races/cancellation | NOT_RUN | Deterministic tests; stress pending |
| SB-045 failure semantics | NOT_RUN | No retry/fallback after bulk start |
| SB-050/051 bounds/deadlines | NOT_RUN | Policy validation; SB-D01/D02 open |
| SB-052 adaptation | NOT_RUN | AdaptivePolicy pure function + test |
| SB-053 shutdown | NOT_RUN | close() test |
| SB-054 targets | NOT_RUN | Local jar 30,757 bytes (dirty-tree, supplementary); latency/call-reduction unmeasured on candidate |
| SB-060/061 observability/accounting | NOT_RUN | Aggregate Metrics; Micrometer pending |
| SB-062 docs/DX | NOT_RUN | README/architecture; consumer examples pending |
| SB-070/071/072/073 verification | NOT_RUN | Unit tests only this increment |
| RG-01..RG-11 | NOT_RUN/BLOCKED | See evidence/release-gates.json; overall NO-GO |
