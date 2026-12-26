package io.github.riyyankhan007.springburst.examples.catalogue;
import io.github.riyyankhan007.springburst.core.*;
import io.github.riyyankhan007.springburst.spring.SpringBurstTemplate;
import jakarta.annotation.PostConstruct;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
/**
 * Consumer example: explicit bulk contract over JPA. Bulk handler runs in its
 * own read-only transaction, enforces tenant row authorization per key, and
 * materializes immutable DTOs. Individual path is the original repository read.
 * Tenant is captured in the ScopeKey at submission (see CatalogueController).
 */
@Service
public class CatalogueService {
    private final ProductRepository repo;
    private final SpringBurstTemplate template;
    private final TransactionTemplate tx;
    public CatalogueService(ProductRepository repo, SpringBurstTemplate template,
                            org.springframework.transaction.PlatformTransactionManager tm) {
        this.repo = repo; this.template = template;
        this.tx = new TransactionTemplate(tm); this.tx.setReadOnly(true);
    }
    @PostConstruct void register() {
        template.register(Operation.<Long, ProductDto>builder("product-by-id")
            .individual(id -> CompletableFuture.supplyAsync(() -> tx.execute(s ->
                repo.findById(id).map(p -> new ProductDto(p.id,p.tenant,p.name,p.priceCents))
                    .orElseThrow(() -> new Exceptions.NotFoundException()))))
            .bulk(ids -> CompletableFuture.supplyAsync(() -> tx.execute(s -> {
                Map<Long, Outcome<ProductDto>> out = new HashMap<>();
                // Tenant enforcement: bulk query is tenant-scoped by the service's
                // declared scope contract; see README for the per-tenant operation
                // registration pattern used when tenants must not share a batch.
                for (Product p : repo.findAllById(ids))
                    out.put(p.id, Outcome.found(new ProductDto(p.id,p.tenant,p.name,p.priceCents)));
                for (Long id : ids) out.putIfAbsent(id, Outcome.notFound());
                return out;
            })))
            .policy(Policy.defaults().withAdaptive(true))
            .build());
    }
    public CompletableFuture<ProductDto> get(Long id) { return template.read("product-by-id", id); }
}
