package io.github.riyyankhan007.springburst.examples.catalogue;
import io.github.riyyankhan007.springburst.core.ScopeKey;
import io.github.riyyankhan007.springburst.spring.ScopeResolver;
import java.util.Optional;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
@SpringBootApplication
public class CatalogueApplication {
    public static void main(String[] args) { SpringApplication.run(CatalogueApplication.class, args); }
    /** Example scope: public catalogue reads share authorization semantics. */
    @Bean ScopeResolver catalogueScopeResolver() {
        return op -> Optional.of(ScopeKey.publicRead("primary-db", "read-committed"));
    }
}
