package io.github.riyyankhan007.springburst.boot;
import io.github.riyyankhan007.springburst.core.Mode;
import org.springframework.boot.context.properties.ConfigurationProperties;
/** springburst.* properties. Disabled by default; mode OFF by default. */
@ConfigurationProperties("springburst")
public class SpringBurstProperties {
    private boolean enabled = false;
    private Mode mode = Mode.OFF;
    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public Mode getMode() { return mode; }
    public void setMode(Mode mode) { this.mode = mode; }
}
