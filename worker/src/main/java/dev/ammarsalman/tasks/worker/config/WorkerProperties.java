package dev.ammarsalman.tasks.worker.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.config.DatabaseProperties;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "tasks")
public class WorkerProperties {

    private final DatabaseProperties database = new DatabaseProperties();
    private final KafkaProperties kafka = new KafkaProperties();

    @NotNull
    private ExecutionMode mode;

    @NotNull
    @Positive
    private Integer leaseDurationSeconds;

    @NotNull
    @Positive
    private Integer leaseRenewSeconds;

    @NotNull
    @PositiveOrZero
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
