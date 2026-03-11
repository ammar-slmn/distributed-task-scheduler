package dev.ammarsalman.tasks.scheduler.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.config.DatabaseProperties;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "tasks")
public class SchedulerProperties {

    private final DatabaseProperties database = new DatabaseProperties();
    private final KafkaProperties kafka = new KafkaProperties();
    private ExecutionMode mode = ExecutionMode.HYBRID_LEASED;
    private int claimBatchSize = 100;
    private int dispatchTimeoutSeconds = 60;
    private int reaperIntervalSeconds = 10;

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

    public int getClaimBatchSize() {
        return claimBatchSize;
    }

    public void setClaimBatchSize(int claimBatchSize) {
        this.claimBatchSize = claimBatchSize;
    }

    public int getDispatchTimeoutSeconds() {
        return dispatchTimeoutSeconds;
    }

    public void setDispatchTimeoutSeconds(int dispatchTimeoutSeconds) {
        this.dispatchTimeoutSeconds = dispatchTimeoutSeconds;
    }

    public int getReaperIntervalSeconds() {
        return reaperIntervalSeconds;
    }

    public void setReaperIntervalSeconds(int reaperIntervalSeconds) {
        this.reaperIntervalSeconds = reaperIntervalSeconds;
    }
}
