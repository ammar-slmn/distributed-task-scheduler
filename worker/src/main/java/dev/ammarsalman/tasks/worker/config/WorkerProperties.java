package dev.ammarsalman.tasks.worker.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.config.DatabaseProperties;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "tasks")
public class WorkerProperties {

    private final DatabaseProperties database = new DatabaseProperties();
    private final KafkaProperties kafka = new KafkaProperties();
    private ExecutionMode mode;
    private Integer leaseDurationSeconds;
    private Integer leaseRenewSeconds;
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

    public Integer getLeaseDurationSeconds() {
        return leaseDurationSeconds;
    }

    public void setLeaseDurationSeconds(Integer leaseDurationSeconds) {
        this.leaseDurationSeconds = leaseDurationSeconds;
    }

    public Integer getLeaseRenewSeconds() {
        return leaseRenewSeconds;
    }

    public void setLeaseRenewSeconds(Integer leaseRenewSeconds) {
        this.leaseRenewSeconds = leaseRenewSeconds;
    }

    public Integer getMaxRetriesDefault() {
        return maxRetriesDefault;
    }

    public void setMaxRetriesDefault(Integer maxRetriesDefault) {
        this.maxRetriesDefault = maxRetriesDefault;
    }
}
