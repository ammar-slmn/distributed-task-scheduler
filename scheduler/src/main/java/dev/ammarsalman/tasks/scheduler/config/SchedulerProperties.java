package dev.ammarsalman.tasks.scheduler.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.config.DatabaseProperties;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.config.ObservabilityProperties;
import dev.ammarsalman.tasks.common.config.RetryProperties;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "tasks")
public class SchedulerProperties {

    @Valid
    private final DatabaseProperties database = new DatabaseProperties();

    @Valid
    private final KafkaProperties kafka = new KafkaProperties();

    @Valid
    private final RetryProperties retry = new RetryProperties();

    @Valid
    private final ObservabilityProperties observability = new ObservabilityProperties();

    @NotNull
    private ExecutionMode mode;

    @NotNull
    @Positive
    private Integer claimBatchSize;

    @NotNull
    @Positive
    private Integer dispatchIntervalSeconds;

    @NotNull
    @Positive
    private Integer dispatchTimeoutSeconds;

    @NotNull
    @Positive
    private Integer reaperIntervalSeconds;

    public DatabaseProperties getDatabase() {
        return database;
    }

    public KafkaProperties getKafka() {
        return kafka;
    }

    public RetryProperties getRetry() {
        return retry;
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

    public Integer getClaimBatchSize() {
        return claimBatchSize;
    }

    public void setClaimBatchSize(Integer claimBatchSize) {
        this.claimBatchSize = claimBatchSize;
    }

    public Integer getDispatchTimeoutSeconds() {
        return dispatchTimeoutSeconds;
    }

    public Integer getDispatchIntervalSeconds() {
        return dispatchIntervalSeconds;
    }

    public void setDispatchIntervalSeconds(Integer dispatchIntervalSeconds) {
        this.dispatchIntervalSeconds = dispatchIntervalSeconds;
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
