package dev.ammarsalman.tasks.worker.config;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.config.DatabaseProperties;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.config.RetryProperties;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.PositiveOrZero;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "tasks")
public class WorkerProperties {

    private static final int POLL_INTERVAL_SAFETY_MARGIN_MS = 60_000;
    static final String UNSUPPORTED_B2_MESSAGE = "MODE=KAFKA_ONLY_B2 is not supported by worker until baseline B2 runtime support lands";

    @Valid
    private final DatabaseProperties database = new DatabaseProperties();

    @Valid
    private final KafkaProperties kafka = new KafkaProperties();

    @Valid
    private final RetryProperties retry = new RetryProperties();

    @Valid
    private final WorkerRuntimeProperties worker = new WorkerRuntimeProperties();

    @NotNull
    private ExecutionMode mode;

    @Positive
    private Integer leaseDurationSeconds;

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

    public RetryProperties getRetry() {
        return retry;
    }

    public WorkerRuntimeProperties getWorker() {
        return worker;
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

    @AssertTrue(message = UNSUPPORTED_B2_MESSAGE)
    boolean isModeSupportedForCurrentPhase() {
        return mode == null || mode != ExecutionMode.KAFKA_ONLY_B2;
    }

    @AssertTrue(message = "tasks.lease-duration-seconds must be configured in HYBRID_LEASED mode")
    boolean isLeaseDurationConfiguredForHybridMode() {
        return !isHybridLeasedMode() || leaseDurationSeconds != null;
    }

    @AssertTrue(message = "tasks.lease-renew-seconds must be configured in HYBRID_LEASED mode")
    boolean isLeaseRenewConfiguredForHybridMode() {
        return !isHybridLeasedMode() || leaseRenewSeconds != null;
    }

    @AssertTrue(message = "tasks.worker.max-handler-runtime-ms must be configured in HYBRID_LEASED mode")
    boolean isMaxHandlerRuntimeConfiguredForHybridMode() {
        return !isHybridLeasedMode() || worker.getMaxHandlerRuntimeMs() != null;
    }

    @AssertTrue(message = "tasks.worker.max-handler-runtime-ms must be less than or equal to tasks.kafka.max-poll-interval-ms - 60000")
    boolean isMaxHandlerRuntimeWithinKafkaPollIntervalBudget() {
        if (!isHybridLeasedMode()) {
            return true;
        }

        if (worker.getMaxHandlerRuntimeMs() == null || kafka.getMaxPollIntervalMs() == null) {
            return false;
        }

        return worker.getMaxHandlerRuntimeMs() <= kafka.getMaxPollIntervalMs() - POLL_INTERVAL_SAFETY_MARGIN_MS;
    }

    @AssertTrue(message = "tasks.kafka.max-poll-records must be 1 in HYBRID_LEASED mode")
    boolean isMaxPollRecordsSingleInHybridMode() {
        return !isHybridLeasedMode() || Integer.valueOf(1).equals(kafka.getMaxPollRecords());
    }

    @AssertTrue(message = "tasks.lease-renew-seconds must be less than tasks.lease-duration-seconds")
    boolean isLeaseRenewIntervalShorterThanLeaseDuration() {
        if (!isHybridLeasedMode()) {
            return true;
        }

        if (leaseDurationSeconds == null || leaseRenewSeconds == null) {
            return true;
        }

        return leaseRenewSeconds < leaseDurationSeconds;
    }

    private boolean isHybridLeasedMode() {
        return mode == ExecutionMode.HYBRID_LEASED;
    }
}
