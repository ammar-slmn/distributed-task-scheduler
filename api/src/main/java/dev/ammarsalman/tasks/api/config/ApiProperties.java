package dev.ammarsalman.tasks.api.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.config.DatabaseProperties;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.config.ObservabilityProperties;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "tasks")
public class ApiProperties {

    private final DatabaseProperties database = new DatabaseProperties();
    private final KafkaProperties kafka = new KafkaProperties();

    @Valid
    private final ObservabilityProperties observability = new ObservabilityProperties();

    @NotNull
    private ExecutionMode mode;

    @NotNull
    @PositiveOrZero
    private Integer maxRetriesDefault;

    public DatabaseProperties getDatabase() {
        return database;
    }

    public KafkaProperties getKafka() {
        return kafka;
    }

    public ObservabilityProperties getObservability() {
        return observability;
    }

    public ExecutionMode getMode() {
        return mode;
    }

    public void setMode(ExecutionMode mode) {
        this.mode = mode;
    }

    public Integer getMaxRetriesDefault() {
        return maxRetriesDefault;
    }

    public void setMaxRetriesDefault(Integer maxRetriesDefault) {
        this.maxRetriesDefault = maxRetriesDefault;
    }
}
