package io.github.riyyankhan007.springburst.benchmarks;

import com.sun.net.httpserver.HttpServer;
import io.github.riyyankhan007.springburst.core.*;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * HTTP downstream benchmark: JDK HttpServer with 2ms injected latency,
 * server-side call counting. Arms: A individual GET, E SpringBurst fixed,
 * F SpringBurst adaptive (bulk POST /products?ids=...). Same seeded
 * sequence, concurrency and correctness checks as BenchmarkMain.
 * Localhost HTTP is supplementary evidence, not production network proof.
 */
public final class HttpBenchmarkMain {
    static final AtomicLong httpCalls = new AtomicLong();
    static HttpClient client;
    static String base;

    public static void main(String[] args) throws Exception {
        Path out = Path.of(args.length > 0 ? args[0] : "evidence/http-benchmark-results.json");
        int requests = args.length > 1 ? Integer.parseInt(args[1]) : 2000;
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newFixedThreadPool(32, r -> {
            Thread t = new Thread(r, "http-bench-server"); t.setDaemon(true); return t;
        }));
        server.createContext("/product", ex -> {
            httpCalls.incrementAndGet();
            sleep(2);
            String q = ex.getRequestURI().getRawQuery(); // id=N
            long id = Long.parseLong(q.substring(3));
            respond(ex, "p" + id);
        });
        server.createContext("/products", ex -> {
            httpCalls.incrementAndGet();
            sleep(2);
            String q = ex.getRequestURI().getRawQuery(); // ids=1,2,3
            StringBuilder sb = new StringBuilder();
            for (String part : q.substring(4).split(",")) {
                if (sb.length() > 0) sb.append(',');
                sb.append(part).append("=p").append(part);
            }
            respond(ex, sb.toString());
        });
        server.start();
        base = "http://127.0.0.1:" + server.getAddress().getPort();
        client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        var rnd = new Random(42);
        long[] keys = new long[requests];
        for (int i = 0; i < requests; i++) keys[i] = 1 + rnd.nextInt(500);

        StringBuilder json = new StringBuilder("{\n \"kind\": \"localhost-http-2ms-latency\",\n \"requests\": ")
            .append(requests).append(",\n \"results\": [\n");
        List<String> rows = new ArrayList<>();
        for (int conc : new int[]{2, 32, 100}) {
            rows.add(run("A-individual-http", conc, keys, null));
            rows.add(run("E-springburst-fixed", conc, keys, false));
            rows.add(run("F-springburst-adaptive", conc, keys, true));
        }
        json.append(String.join(",\n", rows)).append("\n ]\n}\n");
        Files.createDirectories(out.toAbsolutePath().getParent());
        Files.writeString(out, json.toString());
        System.out.println(json);
        server.stop(0);
    }

    static String run(String arm, int conc, long[] keys, Boolean adaptive) throws Exception {
        httpCalls.set(0);
        long[] lat = new long[keys.length];
        AtomicLong correct = new AtomicLong(), failed = new AtomicLong();
        BurstEngine engine = null;
        if (adaptive != null) {
            engine = new BurstEngine(Mode.ACTIVE);
            engine.register(Operation.<Long, String>builder("product-http")
                .individual(id -> individual(id))
                .bulk(ids -> bulk(ids))
                .policy(new Policy(64, Duration.ofMillis(2), 100_000, 1024, 64, 100_000, adaptive, true))
                .build());
        }
        var scope = ScopeKey.of("t0", "bench-principal", "http", "read-committed");
        long t0 = System.nanoTime();
        try (var exec = Executors.newFixedThreadPool(conc)) {
            Semaphore wave = new Semaphore(conc * 4);
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < keys.length; i++) {
                int idx = i;
                wave.acquire();
                BurstEngine eng = engine;
                futures.add(exec.submit(() -> {
                    long s = System.nanoTime();
                    try {
                        String v = eng == null
                            ? individual(keys[idx]).get(30, TimeUnit.SECONDS)
                            : eng.<Long, String>submit("product-http", keys[idx], SubmitOptions.scoped(scope))
                                .get(30, TimeUnit.SECONDS);
                        if (("p" + keys[idx]).equals(v)) correct.incrementAndGet(); else failed.incrementAndGet();
                    } catch (Exception e) { failed.incrementAndGet(); }
                    lat[idx] = System.nanoTime() - s;
                    wave.release();
                    return null;
                }));
            }
            for (var f : futures) f.get();
        }
        if (engine != null) engine.close();
        double secs = (System.nanoTime() - t0) / 1e9;
        Arrays.sort(lat);
        String row = String.format(Locale.ROOT,
            "  {\"arm\":\"%s\",\"concurrency\":%d,\"httpCalls\":%d,\"correct\":%d,\"failed\":%d,\"throughputPerSec\":%.1f,\"p50Ms\":%.3f,\"p95Ms\":%.3f,\"p99Ms\":%.3f}",
            arm, conc, httpCalls.get(), correct.get(), failed.get(), keys.length / secs,
            pct(lat, 50), pct(lat, 95), pct(lat, 99));
        System.out.println(row);
        return row;
    }

    static CompletableFuture<String> individual(long id) {
        var req = HttpRequest.newBuilder(URI.create(base + "/product?id=" + id)).GET().build();
        return client.sendAsync(req, HttpResponse.BodyHandlers.ofString())
            .thenApply(HttpResponse::body);
    }

    static CompletableFuture<Map<Long, Outcome<String>>> bulk(Set<Long> ids) {
        String joined = String.join(",", ids.stream().map(String::valueOf).toList());
        var req = HttpRequest.newBuilder(URI.create(base + "/products?ids=" + joined)).GET().build();
        return client.sendAsync(req, HttpResponse.BodyHandlers.ofString()).thenApply(resp -> {
            Map<Long, Outcome<String>> out = new HashMap<>();
            for (String pair : resp.body().split(",")) {
                String[] kv = pair.split("=", 2);
                out.put(Long.parseLong(kv[0]), Outcome.found(kv[1]));
            }
            return out;
        });
    }

    static void respond(com.sun.net.httpserver.HttpExchange ex, String body) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.sendResponseHeaders(200, b.length);
        try (OutputStream os = ex.getResponseBody()) { os.write(b); }
    }

    static void sleep(int ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    static double pct(long[] sorted, int p) {
        return sorted[Math.min(sorted.length - 1, (int) Math.ceil(p / 100.0 * sorted.length) - 1)] / 1e6;
    }
}
