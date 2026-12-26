# Requirements matrix (mandate increment; PASS only with exact-candidate CI evidence)
| Req | Status | Evidence |
|---|---|---|
| SB-010 DISCOVER/BATCH/DEDUPE/ADAPT/PROTECT | NOT_RUN | Core implements; 23 core tests local pass; CI pending workflow upload |
| SB-011/012/013 boundaries | NOT_RUN | No cache/rewriting; explicit bulk contract |
| SB-020 Java21 JDK-only core | NOT_RUN | Core pom zero runtime deps; jar 46,568 bytes local |
| SB-021 modules | NOT_RUN | core/spring/boot-autoconfigure/starter/observability/examples/benchmarks modules build locally |
| SB-022 Boot3/4, Java25, OS matrix | NOT_RUN | Boot 3.5.16 + 4.2.1 module tests pass locally; Java25/OS matrix in CI workflow (not yet uploaded) |
| SB-030/031/032 flow/modes/API | NOT_RUN | BurstEngine, @BurstRead, SpringBurstTemplate, validator tests |
| SB-033 startup validation | NOT_RUN | BurstReadValidator fail-fast tests |
| SB-040/041 isolation | NOT_RUN | ScopeKey incl operation version; tenant scope tests |
| SB-042 transactions/JPA | NOT_RUN | Caller-tx bypass test; JPA consumer example compiles; real PG integration BLOCKED here |
| SB-043 mapping/terminal outcome | NOT_RUN | Protocol/malformed/partial tests |
| SB-044 races/cancellation | NOT_RUN | Seeded stress + concurrent 1/8/32/100 tests |
| SB-045 failure semantics | NOT_RUN | No retry/fallback after bulk start |
| SB-050/051 bounds/deadlines | NOT_RUN | SB-D01..D13 fixes + adversarial tests |
| SB-052 adaptation | NOT_RUN | Hysteresis/saturation adaptive policy tests |
| SB-053 shutdown | NOT_RUN | Close dispatched+queued tests |
| SB-054 targets | BLOCKED | Jar/routing local pass; >=70% on H2 only, real PG BLOCKED |
| SB-060/061 observability/accounting | NOT_RUN | Micrometer binder, bounded cardinality; SQL counted at JDBC in benchmark |
| SB-062 docs/DX | NOT_RUN | README/examples; fresh-consumer verification pending |
| SB-070/071/072/073 verification | NOT_RUN | Unit/adversarial/benchmark arms A-F; soak 60s local, 1h CI job defined |
| RG-01..RG-11 | NOT_RUN/BLOCKED | See evidence/release-gates.json; overall NO-GO |
