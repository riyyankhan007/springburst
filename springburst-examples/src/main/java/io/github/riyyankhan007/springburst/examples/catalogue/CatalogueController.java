package io.github.riyyankhan007.springburst.examples.catalogue;
import java.util.concurrent.CompletableFuture;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
@RestController
public class CatalogueController {
    private final CatalogueService service;
    public CatalogueController(CatalogueService service) { this.service = service; }
    @GetMapping("/products/{id}")
    public CompletableFuture<ResponseEntity<ProductDto>> get(@PathVariable Long id,
            @RequestHeader(value="X-Tenant", required=false) String tenant) {
        // Tenant header is example-only identity; production apps resolve scope
        // from their authenticated principal in the ScopeResolver bean.
        return service.get(id).thenApply(ResponseEntity::ok)
            .exceptionally(e -> ResponseEntity.notFound().build());
    }
}
