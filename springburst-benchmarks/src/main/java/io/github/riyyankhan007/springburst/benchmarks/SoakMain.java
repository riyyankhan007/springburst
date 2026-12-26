package io.github.riyyankhan007.springburst.benchmarks;

import io.github.riyyankhan007.springburst.core.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/** Sustained soak: continuous mixed load, periodic heap/pending sampling.
 * Usage: SoakMain <output.json> <seconds>. Constitution requires >=3600s for RG-06. */
public final class SoakMain {
    public static void main(String[] args) throws Exception {
        Path out = Path.of(args.length > 0 ? args[0] : "evidence/soak-results.json");
        long seconds = args.length > 1 ? Long.parseLong(args[1]) : 3600;
        var bulkCalls = new AtomicLong();
        long start = System.nanoTime();
        long submitted = 0, correct = 0, incorrect = 0, failed = 0;
        List<String> samples = new ArrayList<>();
        try (var engine = new BurstEngine(Mode.ACTIVE)) {
            engine.register(Operation.<Long, String>builder("op")
                .individual(id -> CompletableFuture.completedFuture("v" + id))
                .bulk(ids -> { bulkCalls.incrementAndGet();
                    Map<Long, Outcome<String>> m = new HashMap<>();
                    ids.forEach(id -> m.put(id, Outcome.found("v" + id)));
                    return CompletableFuture.completedFuture(m); })
                .policy(new Policy(64, Duration.ofMillis(2), 100_000, 1024, 64, 100_000, true, true)).build());
            var scope = ScopeKey.publicRead("db", "snap");
            long deadline = start + seconds * 1_000_000_000L;
            long nextSample = start;
            var rnd = new Random(7L);
            while (System.nanoTime() < deadline) {
                List<CompletableFuture<String>> fs = new ArrayList<>(1000);
                List<Long> ids = new ArrayList<>(1000);
                for (int i = 0; i < 1000; i++) {
                    long id = rnd.nextInt(500);
                    ids.add(id);
                    fs.add(engine.submit("op", id, SubmitOptions.scoped(scope)));
                    submitted++;
                }
                for (int i = 0; i < fs.size(); i++) {
                    try {
                        if (("v" + ids.get(i)).equals(fs.get(i).get(30, TimeUnit.SECONDS))) correct++;
                        else incorrect++;
                    } catch (Exception e) { failed++; }
                }
                if (System.nanoTime() >= nextSample) {
                    Runtime rt = Runtime.getRuntime();
                    samples.add(String.format(Locale.ROOT,
                        "{\"elapsedSec\":%.0f,\"heapUsedBytes\":%d,\"pending\":%d,\"queuedKeys\":%d,\"inFlight\":%d}",
                        (System.nanoTime() - start) / 1e9, rt.totalMemory() - rt.freeMemory(),
                        engine.pendingWaiters(), engine.queuedKeys(), engine.inFlightBatches()));
                    nextSample = System.nanoTime() + 60_000_000_000L;
                }
            }
            var m = engine.metrics().snapshot();
            String json = String.format(Locale.ROOT,
                "{\"seconds\":%d,\"submitted\":%d,\"correct\":%d,\"incorrect\":%d,\"failed\":%d,\"bulkCalls\":%d,"
                + "\"admitted\":%d,\"succeeded\":%d,\"expired\":%d,\"canceled\":%d,\"rejected\":%d,"
                + "\"finalPending\":%d,\"finalQueuedKeys\":%d,\"samples\":[%s]}%n",
                seconds, submitted, correct, incorrect, failed, bulkCalls.get(),
                m.admitted(), m.succeeded(), m.expired(), m.canceled(), m.rejected(),
                engine.pendingWaiters(), engine.queuedKeys(), String.join(",", samples));
            Files.createDirectories(out.toAbsolutePath().getParent());
            Files.writeString(out, json);
            System.out.println(json);
        }
    }
}
