package dev.ammarsalman.tasks.scheduler.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.validation.ValidationAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class SchedulerPropertiesValidationUnitTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ValidationAutoConfiguration.class))
            .withUserConfiguration(TestConfiguration.class);

    @Test
    void failsBindingWhenClaimBatchSizeIsMissing() {
        contextRunner.withPropertyValues(
                        "tasks.mode=HYBRID_LEASED",
                        "tasks.dispatch-interval-seconds=5",
                        "tasks.dispatch-timeout-seconds=60",
                        "tasks.reaper-interval-seconds=10",
                        "tasks.retry.backoff-base-ms=1000",
                        "tasks.retry.backoff-multiplier=2.0",
                        "tasks.retry.backoff-max-ms=60000",
                        "tasks.retry.backoff-jitter-enabled=false")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenRetryBackoffIsMissing() {
        contextRunner.withPropertyValues(
                        "tasks.mode=HYBRID_LEASED",
                        "tasks.claim-batch-size=10",
                        "tasks.dispatch-interval-seconds=5",
                        "tasks.dispatch-timeout-seconds=60",
                        "tasks.reaper-interval-seconds=10")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenRetryJitterIsEnabled() {
        contextRunner.withPropertyValues(
                        "tasks.mode=HYBRID_LEASED",
                        "tasks.claim-batch-size=10",
                        "tasks.dispatch-interval-seconds=5",
                        "tasks.dispatch-timeout-seconds=60",
                        "tasks.reaper-interval-seconds=10",
                        "tasks.retry.backoff-base-ms=1000",
                        "tasks.retry.backoff-multiplier=2.0",
                        "tasks.retry.backoff-max-ms=60000",
                        "tasks.retry.backoff-jitter-enabled=true")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void bindsRetryPropertiesWhenConfigurationIsValid() {
        contextRunner.withPropertyValues(
                        "tasks.mode=HYBRID_LEASED",
                        "tasks.claim-batch-size=10",
                        "tasks.dispatch-interval-seconds=5",
                        "tasks.dispatch-timeout-seconds=60",
                        "tasks.reaper-interval-seconds=10",
                        "tasks.retry.backoff-base-ms=1000",
                        "tasks.retry.backoff-multiplier=2.0",
                        "tasks.retry.backoff-max-ms=60000",
                        "tasks.retry.backoff-jitter-enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    SchedulerProperties properties = context.getBean(SchedulerProperties.class);
                    assertThat(properties.getRetry().getBackoffBaseMs()).isEqualTo(1000);
                    assertThat(properties.getRetry().getBackoffMultiplier()).isEqualTo(2.0);
                    assertThat(properties.getRetry().getBackoffMaxMs()).isEqualTo(60000);
                    assertThat(properties.getRetry().getBackoffJitterEnabled()).isFalse();
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(SchedulerProperties.class)
    static class TestConfiguration {
    }
}
