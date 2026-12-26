package io.github.riyyankhan007.springburst.boot;
import io.github.riyyankhan007.springburst.core.BurstEngine;
import io.github.riyyankhan007.springburst.spring.ScopeResolver;
import io.github.riyyankhan007.springburst.spring.SpringBurstTemplate;
import java.util.Optional;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
/**
 * Opt-in only: requires springburst.enabled=true. Default ScopeResolver returns
 * unknown scope (never batches) until the application declares its tenant/
 * principal/routing/consistency semantics with its own bean.
 */
@AutoConfiguration
@EnableConfigurationProperties(SpringBurstProperties.class)
@ConditionalOnProperty(prefix = "springburst", name = "enabled", havingValue = "true")
public class SpringBurstAutoConfiguration {
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public BurstEngine burstEngine(SpringBurstProperties properties) {
        return new BurstEngine(properties.getMode());
    }
    @Bean
    @ConditionalOnMissingBean
    public ScopeResolver scopeResolver() { return operationId -> Optional.empty(); }
    @Bean
    @ConditionalOnMissingBean
    public SpringBurstTemplate springBurstTemplate(BurstEngine engine, ScopeResolver resolver) {
        return new SpringBurstTemplate(engine, resolver);
    }
}
