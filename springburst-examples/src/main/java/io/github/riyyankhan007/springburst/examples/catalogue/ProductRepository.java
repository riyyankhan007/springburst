package io.github.riyyankhan007.springburst.examples.catalogue;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
public interface ProductRepository extends JpaRepository<Product, Long> {
    @Query("select p from Product p where p.tenant = :tenant and p.id in :ids")
    List<Product> findByTenantAndIds(@Param("tenant") String tenant, @Param("ids") List<Long> ids);
    @Query("select p from Product p where p.tenant = :tenant and p.id = :id")
    java.util.Optional<Product> findByTenantAndId(@Param("tenant") String tenant, @Param("id") Long id);
}
