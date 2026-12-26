package io.github.riyyankhan007.springburst.benchmarks;

import io.github.riyyankhan007.springburst.core.*;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.*;
import java.nio.file.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import net.fs.opk.batching.*;
import org.dataloader.*;

/**
 * Pre-registered benchmark (docs/benchmark-preregistration.md). Arms:
 * A individual JDBC, B handwritten fixed-window batcher, C Request Batcher,
 * D Java DataLoader (caching disabled, scheduled dispatch), E SpringBurst
 * fixed, F SpringBurst adaptive. Identical request sequences, tenant
 * authorization, deadlines and correctness checks. SQL calls counted at the
 * JDBC execution point. Real PostgreSQL via Zonky embedded if it starts;
 * otherwise H2, labelled in results (RG-03 then BLOCKED, not PASS).
 */
public final class BenchmarkMain {
    static final int PRODUCTS = 2000;
    static final AtomicLong sqlCalls = new AtomicLong();
    static String jdbcUrl, dbKind;
    static final ArrayBlockingQueue<Connection> pool = new ArrayBlockingQueue<>(16);
    // Dedicated downstream executor for every arm (previously common-pool
    // supplyAsync, parallelism ~cores-1, bottlenecked bulk arms unevenly:
    // Request Batcher runs bulk on its own runner thread). Sized to pool.
    static final ExecutorService downstream = Executors.newFixedThreadPool(16, r -> {
        Thread t = new Thread(r, "bench-downstream"); t.setDaemon(true); return t;
    });

    record Req(long id, String tenant) {}
    record Result(String arm, String scenario, int requests, long sqlCalls, long correct,
                  long incorrect, long failed, double throughputPerSec,
                  double p50Ms, double p95Ms, double p99Ms, long heapUsedBytes, int threads) {}

    public static void main(String[] args) throws Exception {
        Path out = Path.of(args.length > 0 ? args[0] : "evidence/benchmark-results.json");
        int requests = args.length > 1 ? Integer.parseInt(args[1]) : 2000;
        setupDb();
        List<Result> results = new ArrayList<>();
        // scenarios: name, concurrency, uniqueKeys, tenants, downstreamDelayMs
        Object[][] scenarios = {
            {"low-traffic", 2, 500, 1, 0},
            {"moderate", 32, 500, 1, 0},
            {"high", 100, 500, 1, 0},
            {"burst-duplicate-heavy", 100, 50, 1, 0},
            {"unique-keys", 100, 2000, 1, 0},
            {"mixed-tenants", 100, 500, 8, 0},
            {"slow-downstream", 32, 500, 1, 5},
            {"network-latency-2ms", 32, 500, 1, 2},
            {"pool-saturation", 100, 500, 1, 5},
        };
        for (Object[] s : scenarios) {
            String name = (String) s[0];
            int conc = (int) s[1], uniq = (int) s[2], tenants = (int) s[3], delay = (int) s[4];
            List<Req> reqs = sequence(requests, uniq, tenants, 42L);
            System.out.println("arm A "+name); results.add(runArm("A-individual-jdbc", name, reqs, conc, delay, (r, f) -> individual(r, delay).whenComplete((v,e)->f.complete(v))));
            System.out.println("arm B "+name); System.out.flush(); results.add(runHandwritten(name, reqs, conc, delay));
            System.out.println("arm C "+name); System.out.flush(); results.add(runRequestBatcher(name, reqs, conc, delay));
            System.out.println("arm D "+name); System.out.flush(); results.add(runDataLoader(name, reqs, conc, delay));
            System.out.println("arm E "+name); System.out.flush(); results.add(runSpringBurst("E-springburst-fixed", name, reqs, conc, delay, false));
            System.out.println("arm F "+name); System.out.flush(); results.add(runSpringBurst("F-springburst-adaptive", name, reqs, conc, delay, true));
            System.out.println("scenario done: " + name); System.out.flush();
        }
        // Core routing overhead micro-measure (OFF submit path excluded; ACTIVE admit)
        double routingP95 = routingOverheadP95();
        StringBuilder json = new StringBuilder();
        json.append("{\n \"dbKind\": \"").append(dbKind).append("\",\n");
        json.append(" \"requestsPerScenario\": ").append(requests).append(",\n");
        json.append(" \"coreRoutingP95Ms\": ").append(routingP95).append(",\n \"results\": [\n");
        for (int i = 0; i < results.size(); i++) {
            Result r = results.get(i);
            json.append(String.format(Locale.ROOT,
              "  {\"arm\":\"%s\",\"scenario\":\"%s\",\"requests\":%d,\"sqlCalls\":%d,\"correct\":%d,\"incorrect\":%d,\"failed\":%d,\"throughputPerSec\":%.1f,\"p50Ms\":%.3f,\"p95Ms\":%.3f,\"p99Ms\":%.3f,\"heapUsedBytes\":%d,\"threads\":%d}%s\n",
              r.arm(), r.scenario(), r.requests(), r.sqlCalls(), r.correct(), r.incorrect(), r.failed(),
              r.throughputPerSec(), r.p50Ms(), r.p95Ms(), r.p99Ms(), r.heapUsedBytes(), r.threads(),
              i + 1 < results.size() ? "," : ""));
        }
        json.append(" ]\n}\n");
        Files.createDirectories(out.toAbsolutePath().getParent());
        Files.writeString(out, json.toString());
        System.out.println(json);
    }

    static List<Req> sequence(int n, int uniq, int tenants, long seed) {
        var rnd = new Random(seed);
        List<Req> reqs = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            long id = 1 + rnd.nextInt(uniq);
            // product tenant is deterministic: tenant = id % 8; request tenant matches
            // for authorized reads, mixed-tenants scenario still authorized per product.
            String tenant = "t" + (tenants == 1 ? 0 : (id % tenants));
            reqs.add(new Req(id, tenant));
        }
        return reqs;
    }

    interface Submitter { void submit(Req r, CompletableFuture<String> f) throws Exception; }

    static Result runArm(String arm, String scenario, List<Req> reqs, int conc, int delay, Submitter sub) throws Exception {
        sqlCalls.set(0);
        long[] lat = new long[reqs.size()];
        AtomicLong correct = new AtomicLong(), incorrect = new AtomicLong(), failed = new AtomicLong();
        long t0 = System.nanoTime();
        try (var exec = Executors.newFixedThreadPool(conc)) {
            List<Future<?>> futures = new ArrayList<>();
            // submit in waves of conc*4 to model concurrent clients, not unbounded queue
            Semaphore wave = new Semaphore(conc * 4);
            for (int i = 0; i < reqs.size(); i++) {
                final int idx = i; Req r = reqs.get(i);
                wave.acquire();
                futures.add(exec.submit(() -> {
                    long s = System.nanoTime();
                    var f = new CompletableFuture<String>();
                    try {
                        sub.submit(r, f);
                        String v = f.get(30, TimeUnit.SECONDS);
                        if (("p" + r.id()).equals(v)) correct.incrementAndGet(); else incorrect.incrementAndGet();
                    } catch (Exception e) { failed.incrementAndGet(); }
                    lat[idx] = System.nanoTime() - s;
                    wave.release();
                    return null;
                }));
            }
            for (Future<?> fu : futures) fu.get();
        }
        double secs = (System.nanoTime() - t0) / 1e9;
        Arrays.sort(lat);
        Runtime rt = Runtime.getRuntime();
        return new Result(arm, scenario, reqs.size(), sqlCalls.get(), correct.get(), incorrect.get(),
            failed.get(), reqs.size() / secs, pct(lat, 50), pct(lat, 95), pct(lat, 99),
            rt.totalMemory() - rt.freeMemory(), Thread.activeCount());
    }

    static double pct(long[] sorted, int p) {
        return sorted[Math.min(sorted.length - 1, (int) Math.ceil(p / 100.0 * sorted.length) - 1)] / 1e6;
    }

    static CompletableFuture<String> individual(Req r, int delay) {
        return CompletableFuture.supplyAsync(() -> {
            sleep(delay);
            try {
                Connection c = borrow();
                try (PreparedStatement ps = c.prepareStatement(
                        "select name from products where tenant=? and id=?")) {
                    ps.setString(1, r.tenant()); ps.setLong(2, r.id());
                    sqlCalls.incrementAndGet();
                    try (ResultSet rs = ps.executeQuery()) {
                        return rs.next() ? rs.getString(1) : null;
                    }
                } finally { pool.offer(c); }
            } catch (Exception e) { throw new CompletionException(e); }
        }, downstream);
    }

    static Map<Long, String> bulkJdbc(String tenant, Set<Long> ids, int delay) {
        sleep(delay);
        Map<Long, String> out = new HashMap<>();
        if (ids.isEmpty()) return out;
        String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
        try {
            Connection c = borrow();
            try (PreparedStatement ps = c.prepareStatement(
                    "select id,name from products where tenant=? and id in (" + placeholders + ")")) {
                ps.setString(1, tenant);
                int i = 2; for (Long id : ids) ps.setLong(i++, id);
                sqlCalls.incrementAndGet();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) out.put(rs.getLong(1), rs.getString(2));
                }
            } finally { pool.offer(c); }
        } catch (Exception e) { throw new CompletionException(e); }
        return out;
    }

    static void sleep(int ms) { if (ms > 0) { try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); } } }
    static Connection borrow() throws Exception { return pool.poll(30, TimeUnit.SECONDS); }

    // B: handwritten fixed-window batcher, tenant-partitioned, dedup in window
    static Result runHandwritten(String scenario, List<Req> reqs, int conc, int delay) throws Exception {
        Map<String, Map<Long, List<CompletableFuture<String>>>> queues = new ConcurrentHashMap<>();
        ScheduledExecutorService sched = Executors.newSingleThreadScheduledExecutor();
        AtomicBoolean scheduled = new AtomicBoolean();
        Runnable flush = () -> {
            scheduled.set(false);
            for (var e : queues.entrySet()) {
                Map<Long, List<CompletableFuture<String>>> batch;
                synchronized (e.getValue()) { batch = new HashMap<>(e.getValue()); e.getValue().clear(); }
                if (batch.isEmpty()) continue;
                CompletableFuture.supplyAsync(() -> bulkJdbc(e.getKey(), batch.keySet(), delay), downstream)
                    .whenComplete((res, err) -> batch.forEach((id, fs) -> fs.forEach(f -> {
                        if (err != null) f.completeExceptionally(err); else f.complete(res.get(id));
                    })));
            }
        };
        Result r = runArm("B-handwritten", scenario, reqs, conc, delay, (req, f) -> {
            var q = queues.computeIfAbsent(req.tenant(), t -> new HashMap<>());
            synchronized (q) { q.computeIfAbsent(req.id(), k -> new ArrayList<>()).add(f); }
            if (scheduled.compareAndSet(false, true)) sched.schedule(flush, 2, TimeUnit.MILLISECONDS);
        });
        sched.shutdownNow();
        return r;
    }

    // C: Request Batcher (net.sf.opk:request-batcher:0.2), one queue per tenant
    static Result runRequestBatcher(String scenario, List<Req> reqs, int conc, int delay) throws Exception {
        Map<String, BatchQueue<Long, String>> queues = new ConcurrentHashMap<>();
        List<Thread> runners = new ArrayList<>();
        Result r = runArm("C-request-batcher", scenario, reqs, conc, delay, (req, f) -> {
            var q = queues.computeIfAbsent(req.tenant(), tenant -> {
                var queue = new BatchQueue<Long, String>(100_000, 2, TimeUnit.MILLISECONDS, 30, TimeUnit.SECONDS, "bench-" + tenant);
                // BatchRunnerFactory default acquire timeout is 5s and the queue
                // lingers up to that timeout; documented acquireBatch API with a
                // 2ms timeout is the equivalent-window configuration.
                Runnable runner = () -> {
                    try {
                        while (!queue.isShutdownComplete()) {
                            List<BatchElement<Long, String>> batch = new ArrayList<>();
                            queue.acquireBatch(2, TimeUnit.MILLISECONDS, 64, batch);
                            if (batch.isEmpty()) continue;
                            Set<Long> ids = new LinkedHashSet<>();
                            batch.forEach(e -> ids.add(e.getInputValue()));
                            Map<Long, String> res = bulkJdbc(tenant, ids, delay);
                            batch.forEach(e -> {
                                String v = res.get(e.getInputValue());
                                if (v != null) e.success(v); else e.error(new NoSuchElementException());
                            });
                        }
                    } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                };
                Thread t = new Thread(runner, "request-batcher-runner"); t.setDaemon(true); t.start();
                synchronized (runners) { runners.add(t); }
                return queue;
            });
            var bf = q.enqueue(req.id());
            if (bf == null) f.completeExceptionally(new RejectedExecutionException("queue full"));
            else bf.whenComplete((v, e) -> { if (e != null) f.completeExceptionally(e); else f.complete(v); });
        });
        queues.values().forEach(BatchQueue::shutdown);
        return r;
    }

    // D: Java DataLoader, caching disabled, scheduled dispatch every 2ms, per tenant
    static Result runDataLoader(String scenario, List<Req> reqs, int conc, int delay) throws Exception {
        Map<String, DataLoader<Long, String>> loaders = new ConcurrentHashMap<>();
        ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor();
        ticker.scheduleAtFixedRate(() -> loaders.values().forEach(DataLoader::dispatch), 2, 2, TimeUnit.MILLISECONDS);
        Result r = runArm("D-dataloader", scenario, reqs, conc, delay, (req, f) -> {
            var loader = loaders.computeIfAbsent(req.tenant(), tenant -> {
                MappedBatchLoader<Long, String> ml = ids ->
                    CompletableFuture.supplyAsync(() -> bulkJdbc(tenant, ids, delay), downstream);
                return DataLoaderFactory.newMappedDataLoader(ml,
                    DataLoaderOptions.newOptions().setMaxBatchSize(64).setCachingEnabled(false).build());
            });
            loader.load(req.id()).whenComplete((v, e) -> { if (e != null) f.completeExceptionally(e); else f.complete(v); });
        });
        ticker.shutdownNow();
        return r;
    }

    static Result runSpringBurst(String arm, String scenario, List<Req> reqs, int conc, int delay, boolean adaptive) throws Exception {
        try (var engine = new BurstEngine(Mode.ACTIVE)) {
            // one operation; scope partitions tenants (bulk handler receives only
            // same-tenant keys, but handler needs tenant: encode via per-tenant ops)
            Set<String> tenants = new TreeSet<>();
            reqs.forEach(r -> tenants.add(r.tenant()));
            for (String tenant : tenants) {
                engine.register(Operation.<Long, String>builder("product-" + tenant)
                    .individual(id -> individual(new Req(id, tenant), delay))
                    .bulk(ids -> CompletableFuture.supplyAsync(() -> {
                        Map<Long, String> res = bulkJdbc(tenant, ids, delay);
                        Map<Long, Outcome<String>> out = new HashMap<>();
                        ids.forEach(id -> out.put(id, res.containsKey(id) ? Outcome.found(res.get(id)) : Outcome.notFound()));
                        return out;
                    }, downstream))
                    .policy(new Policy(64, Duration.ofMillis(2), 100_000, 1024, 64, 100_000, adaptive, true))
                    .build());
            }
            return runArm(arm, scenario, reqs, conc, delay, (req, f) -> {
                var scope = ScopeKey.of(req.tenant(), "bench-principal", "primary-db", "read-committed");
                engine.<Long,String>submit("product-" + req.tenant(), req.id(), SubmitOptions.scoped(scope))
                    .whenComplete((v, e) -> { if (e != null) f.completeExceptionally(e); else f.complete(v); });
            });
        }
    }

    static double routingOverheadP95() throws Exception {
        try (var engine = new BurstEngine(Mode.ACTIVE)) {
            engine.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> { Map<Long, Outcome<String>> m = new HashMap<>();
                    ids.forEach(id -> m.put(id, Outcome.found("v" + id)));
                    return CompletableFuture.completedFuture(m); })
                .policy(new Policy(64, Duration.ofMillis(2), 1_000_000, 16, 64, 100_000, false, true)).build());
            var scope = ScopeKey.publicRead("db", "snap");
            int n = 20_000;
            long[] lat = new long[n];
            List<CompletableFuture<String>> fs = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                long s = System.nanoTime();
                fs.add(engine.submit("op", (long) (i % 500), SubmitOptions.scoped(scope)));
                lat[i] = System.nanoTime() - s;
            }
            for (var f : fs) f.get(30, TimeUnit.SECONDS);
            Arrays.sort(lat);
            return pct(lat, 95);
        }
    }

    static void setupDb() throws Exception {
        String envUrl = System.getenv("SPRINGBURST_JDBC_URL");
        if (envUrl != null && !envUrl.isBlank()) {
            // CI PostgreSQL service (real PostgreSQL, RG-03 route).
            jdbcUrl = envUrl; dbKind = "postgresql-service";
            String user = System.getenv().getOrDefault("SPRINGBURST_JDBC_USER", "postgres");
            String pass = System.getenv().getOrDefault("SPRINGBURST_JDBC_PASSWORD", "postgres");
            for (int i = 0; i < 16; i++) pool.offer(DriverManager.getConnection(jdbcUrl, user, pass));
            seed(); return;
        }
        EmbeddedPostgres pg = null;
        try {
            pg = EmbeddedPostgres.builder().setPort(0).start();
            jdbcUrl = pg.getJdbcUrl("postgres", "postgres");
            dbKind = "postgresql-embedded-zonky";
            System.out.println("Embedded PostgreSQL started: " + jdbcUrl.replaceAll("password=[^&]*", ""));
        } catch (Throwable t) {
            System.out.println("Embedded PostgreSQL unavailable (" + t + "); falling back to H2 (labelled, RG-03 BLOCKED)");
            jdbcUrl = "jdbc:h2:mem:bench;DB_CLOSE_DELAY=-1";
            dbKind = "h2-fallback";
        }
        String user = dbKind.startsWith("postgresql") ? "postgres" : "sa";
        String pass = dbKind.startsWith("postgresql") ? "postgres" : "";
        for (int i = 0; i < 16; i++) pool.offer(DriverManager.getConnection(jdbcUrl, user, pass));
        seed();
    }

    static void seed() throws Exception {
        Connection c = borrow();
        try (Statement st = c.createStatement()) {
            st.execute("drop table if exists products");
            st.execute("create table products(tenant varchar(16), id bigint, name varchar(64), price_cents bigint, primary key(tenant,id))");
            try (PreparedStatement ps = c.prepareStatement("insert into products(tenant,id,name,price_cents) values(?,?,?,?)")) {
                for (int t = 0; t < 8; t++) for (long id = 1; id <= PRODUCTS; id++) {
                    ps.setString(1, "t" + t);
                    ps.setLong(2, id);
                    ps.setString(3, "p" + id);
                    ps.setLong(4, id * 100);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
        } finally { pool.offer(c); }
    }
}
