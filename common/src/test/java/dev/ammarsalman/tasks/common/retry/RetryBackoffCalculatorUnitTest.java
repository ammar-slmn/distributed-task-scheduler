package dev.ammarsalman.tasks.common.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ammarsalman.tasks.common.config.RetryProperties;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryBackoffCalculatorUnitTest {

    @Test
    void calculatesDeterministicExponentialBackoff() {
        RetryBackoffCalculator calculator = new RetryBackoffCalculator(retryProperties());

        assertThat(calculator.calculateDelay(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(calculator.calculateDelay(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(calculator.calculateDelay(3)).isEqualTo(Duration.ofSeconds(4));
    }

    @Test
    void capsBackoffAtConfiguredMaximum() {
        RetryBackoffCalculator calculator = new RetryBackoffCalculator(retryProperties());

        assertThat(calculator.calculateDelay(10)).isEqualTo(Duration.ofSeconds(60));
    }

    @Test
    void rejectsNonPositiveAttempts() {
        RetryBackoffCalculator calculator = new RetryBackoffCalculator(retryProperties());

        assertThatThrownBy(() -> calculator.calculateDelay(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("attempts must be positive");
    }

    private RetryProperties retryProperties() {
        RetryProperties retryProperties = new RetryProperties();
        retryProperties.setBackoffBaseMs(1000);
        retryProperties.setBackoffMultiplier(2.0);
        retryProperties.setBackoffMaxMs(60000);
        retryProperties.setBackoffJitterEnabled(false);
        return retryProperties;
    }
}
