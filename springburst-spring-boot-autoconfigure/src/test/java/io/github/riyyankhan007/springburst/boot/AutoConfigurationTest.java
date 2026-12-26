package io.github.riyyankhan007.springburst.boot;
import static org.assertj.core.api.Assertions.assertThat;
import io.github.riyyankhan007.springburst.core.BurstEngine;
import io.github.riyyankhan007.springburst.core.Mode;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
class AutoConfigurationTest {
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(SpringBurstAutoConfiguration.class));
    @Test void disabledByDefault() {
        runner.run(ctx -> assertThat(ctx).doesNotHaveBean(BurstEngine.class));
    }
    @Test void optInOffByDefaultMode() {
        runner.withPropertyValues("springburst.enabled=true").run(ctx -> {
            assertThat(ctx).hasSingleBean(BurstEngine.class);
            assertThat(ctx.getBean(BurstEngine.class).mode()).isEqualTo(Mode.OFF);
        });
    }
    @Test void activeModeProperty() {
        runner.withPropertyValues("springburst.enabled=true","springburst.mode=ACTIVE").run(ctx ->
            assertThat(ctx.getBean(BurstEngine.class).mode()).isEqualTo(Mode.ACTIVE));
    }
}
