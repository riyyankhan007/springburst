package io.github.riyyankhan007.springburst.spring;
import java.lang.annotation.*;
/**
 * Explicit opt-in marker for a side-effect-free keyed read with a declared bulk
 * handler bean/method. Annotation alone never activates batching: the engine
 * mode (default OFF) and explicit operation registration control execution.
 * Self-invocation/proxy limits apply; the programmatic
 * {@link SpringBurstTemplate} API is the supported path where AOP cannot intercept.
 */
@Target(ElementType.METHOD) @Retention(RetentionPolicy.RUNTIME) @Documented
public @interface BurstRead {
    String operation();
    String batchMethod();
    String version() default "1";
}
