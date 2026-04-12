package dev.ammarsalman.tasks.worker.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.PropertySource;

public class WorkerUnsupportedModeEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    static final String UNSUPPORTED_B2_MESSAGE = "MODE=KAFKA_ONLY_B2 is not supported by worker until Phase 7";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        String mode = resolveMode(environment);
        if (ExecutionMode.KAFKA_ONLY_B2.name().equals(mode)) {
            throw new IllegalStateException(UNSUPPORTED_B2_MESSAGE);
        }
    }

    @Override
    public int getOrder() {
        return ConfigDataEnvironmentPostProcessor.ORDER + 1;
    }

    private String resolveMode(ConfigurableEnvironment environment) {
        for (PropertySource<?> propertySource : environment.getPropertySources()) {
            String configuredMode = resolveRawProperty(propertySource, "tasks.mode");
            if (configuredMode != null) {
                return configuredMode;
            }

            String modeEnvVar = resolveRawProperty(propertySource, "MODE");
            if (modeEnvVar != null) {
                return modeEnvVar;
            }
        }

        return null;
    }

    private String resolveRawProperty(PropertySource<?> propertySource, String propertyName) {
        Object value = propertySource.getProperty(propertyName);
        if (value == null) {
            return null;
        }

        String stringValue = value.toString().trim();
        if (stringValue.isEmpty() || stringValue.contains("${")) {
            return null;
        }

        return stringValue;
    }
}
