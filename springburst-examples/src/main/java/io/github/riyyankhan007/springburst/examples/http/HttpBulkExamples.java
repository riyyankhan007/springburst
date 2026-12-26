package io.github.riyyankhan007.springburst.examples.http;
import io.github.riyyankhan007.springburst.core.Outcome;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import org.springframework.web.client.RestClient;
import org.springframework.web.reactive.function.client.WebClient;
/**
 * Explicit bulk HTTP handler examples. RestClient handler blocks, so it runs
 * on the caller's supplied executor via supplyAsync in real wiring; WebClient
 * handler is fully non-blocking and never blocks an event-loop thread.
 * Downstream must expose an equivalent bulk endpoint; SpringBurst does not
 * invent one.
 */
public final class HttpBulkExamples {
    private HttpBulkExamples() {}
    public record ItemDto(long id, String name) {}
    public static Map<Long, Outcome<ItemDto>> restClientBulk(RestClient client, Set<Long> ids) {
        ItemDto[] items = client.get().uri("/items?ids={ids}", String.join(",", ids.stream().map(String::valueOf).toList()))
            .retrieve().body(ItemDto[].class);
        Map<Long, Outcome<ItemDto>> out = new HashMap<>();
        if (items != null) for (ItemDto i : items) out.put(i.id(), Outcome.found(i));
        for (Long id : ids) out.putIfAbsent(id, Outcome.notFound());
        return out;
    }
    public static CompletableFuture<Map<Long, Outcome<ItemDto>>> webClientBulk(WebClient client, Set<Long> ids) {
        return client.get().uri("/items?ids={ids}", String.join(",", ids.stream().map(String::valueOf).toList()))
            .retrieve().bodyToFlux(ItemDto.class).collectList()
            .map(items -> {
                Map<Long, Outcome<ItemDto>> out = new HashMap<>();
                for (ItemDto i : items) out.put(i.id(), Outcome.found(i));
                for (Long id : ids) out.putIfAbsent(id, Outcome.notFound());
                return out;
            }).toFuture();
    }
}
