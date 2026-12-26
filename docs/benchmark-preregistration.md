# Benchmark pre-registration (written before benchmark execution)
Arms: A individual JDBC; B handwritten fixed-window batcher; C Request Batcher
(net.sf.opk:request-batcher:0.2, MIT); D Java DataLoader
(com.graphql-java:java-dataloader:6.0.0, caching disabled, 2ms scheduled
dispatch); E SpringBurst fixed; F SpringBurst adaptive.
Workload: e-commerce product catalogue, 2000 products x 8 tenants, identical
seeded (42) request sequences per arm, 2000 requests/scenario, tenant
authorization predicate in every SQL statement, correctness = exact name match.
Scenarios: low-traffic (2 clients), moderate (32), high (100),
burst-duplicate-heavy (100 clients, 50 unique keys), unique-keys (100, 2000
unique), mixed-tenants (100, 8 tenants), slow-downstream (32, +5ms handler delay,
labelled simulated latency).
Batch policy all arms: max batch 64, window 2ms. SQL counted at JDBC execute.
Success criteria: zero incorrect; >=70% SQL reduction vs A on high/burst
scenario for RG-03 consideration; latency p95 reported, no cherry-picking:
all scenarios/arms published including where competitors win.
Database: embedded PostgreSQL (Zonky) if it starts in the execution
environment, else H2 labelled fallback and RG-03 remains BLOCKED.
Generated catalogue data = synthetic data with real I/O, not production proof.
