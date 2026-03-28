package dev.ammarsalman.tasks.api.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.config.DatabaseProperties;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "tasks")
public class ApiProperties {

    private final DatabaseProperties database = new DatabaseProperties();
    private final KafkaProperties kafka = new KafkaProperties();
    private ExecutionMode mode;
    private Integer maxRetriesDefault;

    public DatabaseProperties getDatabase() {
        return database;
    }

    public KafkaProperties getKafka() {
        return kafka;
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
