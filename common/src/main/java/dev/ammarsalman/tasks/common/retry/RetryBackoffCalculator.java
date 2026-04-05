package dev.ammarsalman.tasks.common.retry;

import dev.ammarsalman.tasks.common.config.RetryProperties;
import java.time.Duration;

public class RetryBackoffCalculator {

    private final RetryProperties retryProperties;

    public RetryBackoffCalculator(RetryProperties retryProperties) {
        this.retryProperties = retryProperties;
    }

    public Duration calculateDelay(int attempts) {
        if (attempts < 1) {
            throw new IllegalArgumentException("attempts must be positive");
        }

        double exponentialDelay = retryProperties.getBackoffBaseMs() * Math.pow(retryProperties.getBackoffMultiplier(), attempts - 1);
        long cappedDelayMillis = Math.min(Math.round(exponentialDelay), retryProperties.getBackoffMaxMs().longValue());
        return Duration.ofMillis(cappedDelayMillis);
    }
}
