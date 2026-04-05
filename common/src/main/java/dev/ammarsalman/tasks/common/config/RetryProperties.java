package dev.ammarsalman.tasks.common.config;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

public class RetryProperties {

    @NotNull
    @Positive
    private Integer backoffBaseMs;

    @NotNull
    @DecimalMin("1.0")
    private Double backoffMultiplier;

    @NotNull
    @Positive
    private Integer backoffMaxMs;

    @NotNull
    private Boolean backoffJitterEnabled;

    public Integer getBackoffBaseMs() {
        return backoffBaseMs;
    }

    public void setBackoffBaseMs(Integer backoffBaseMs) {
        this.backoffBaseMs = backoffBaseMs;
    }

    public Double getBackoffMultiplier() {
        return backoffMultiplier;
    }

    public void setBackoffMultiplier(Double backoffMultiplier) {
        this.backoffMultiplier = backoffMultiplier;
    }

    public Integer getBackoffMaxMs() {
        return backoffMaxMs;
    }

    public void setBackoffMaxMs(Integer backoffMaxMs) {
        this.backoffMaxMs = backoffMaxMs;
    }

    public Boolean getBackoffJitterEnabled() {
        return backoffJitterEnabled;
    }

    public void setBackoffJitterEnabled(Boolean backoffJitterEnabled) {
        this.backoffJitterEnabled = backoffJitterEnabled;
    }

    @AssertTrue(message = "tasks.retry.backoff-max-ms must be greater than or equal to tasks.retry.backoff-base-ms")
    boolean isBackoffMaxAtLeastBase() {
        if (backoffBaseMs == null || backoffMaxMs == null) {
            return true;
        }

        return backoffMaxMs >= backoffBaseMs;
    }

    @AssertTrue(message = "tasks.retry.backoff-jitter-enabled must remain false until jitter support is implemented")
    boolean isBackoffJitterDisabledForCurrentPhase() {
        return backoffJitterEnabled == null || !backoffJitterEnabled;
    }
}
