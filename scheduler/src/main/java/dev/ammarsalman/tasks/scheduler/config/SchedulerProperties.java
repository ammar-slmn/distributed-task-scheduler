package dev.ammarsalman.tasks.scheduler.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.config.DatabaseProperties;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "tasks")
public class SchedulerProperties {

    private final DatabaseProperties database = new DatabaseProperties();
    private final KafkaProperties kafka = new KafkaProperties();
    private ExecutionMode mode;
    private Integer claimBatchSize;
    private Integer dispatchTimeoutSeconds;
    private Integer reaperIntervalSeconds;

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

    public Integer getClaimBatchSize() {
        return claimBatchSize;
    }

    public void setClaimBatchSize(Integer claimBatchSize) {
        this.claimBatchSize = claimBatchSize;
    }

    public Integer getDispatchTimeoutSeconds() {
        return dispatchTimeoutSeconds;
    }

    public void setDispatchTimeoutSeconds(Integer dispatchTimeoutSeconds) {
        this.dispatchTimeoutSeconds = dispatchTimeoutSeconds;
    }

    public Integer getReaperIntervalSeconds() {
        return reaperIntervalSeconds;
    }

    public void setReaperIntervalSeconds(Integer reaperIntervalSeconds) {
        this.reaperIntervalSeconds = reaperIntervalSeconds;
    }
}
