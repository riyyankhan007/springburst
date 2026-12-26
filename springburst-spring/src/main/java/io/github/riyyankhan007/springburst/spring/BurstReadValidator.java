package io.github.riyyankhan007.springburst.spring;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
/** Startup validation for @BurstRead declarations: fail fast, actionable. */
public final class BurstReadValidator {
    private BurstReadValidator() {}
    public static List<String> validate(Class<?> beanType) {
        List<String> errors = new ArrayList<>();
        for (Method m : beanType.getDeclaredMethods()) {
            BurstRead ann = m.getAnnotation(BurstRead.class);
            if (ann == null) continue;
            if (ann.operation().isBlank()) errors.add(m.getName() + ": operation must be non-blank");
            if (m.getParameterCount() != 1) errors.add(m.getName() + ": @BurstRead method must take exactly one key parameter");
            if (!CompletableFuture.class.isAssignableFrom(m.getReturnType()))
                errors.add(m.getName() + ": @BurstRead method must return CompletableFuture");
            boolean bulkFound = false;
            for (Method b : beanType.getDeclaredMethods()) {
                if (b.getName().equals(ann.batchMethod()) && b.getParameterCount() == 1
                        && Set.class.isAssignableFrom(b.getParameterTypes()[0])
                        && !Modifier.isPrivate(b.getModifiers())) bulkFound = true;
            }
            if (!bulkFound) errors.add(m.getName() + ": bulk method '" + ann.batchMethod()
                    + "' not found (expected non-private method taking Set<K>)");
        }
        return errors;
    }
    public static void validateOrThrow(Class<?> beanType) {
        List<String> errors = validate(beanType);
        if (!errors.isEmpty())
            throw new IllegalStateException("Invalid @BurstRead configuration in "
                    + beanType.getName() + ": " + String.join("; ", errors));
    }
}
