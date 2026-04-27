package dev.ammarsalman.tasks.worker.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.validation.ValidationAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class WorkerPropertiesValidationUnitTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ValidationAutoConfiguration.class))
            .withUserConfiguration(TestConfiguration.class);

    @Test
    void failsBindingWhenLeaseDurationIsMissing() {
        contextRunner.withPropertyValues(validPropertiesWithout("tasks.lease-duration-seconds=30"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenLeaseRenewIntervalIsMissingInHybridMode() {
        contextRunner.withPropertyValues(validPropertiesWithout("tasks.lease-renew-seconds=10"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenMaxHandlerRuntimeIsMissingInHybridMode() {
        contextRunner.withPropertyValues(validPropertiesWithout("tasks.worker.max-handler-runtime-ms=240000"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenModeIsKafkaOnlyB2() {
        contextRunner.withPropertyValues(
                        validPropertiesWithout(
                                new String[] {
                                        "tasks.mode=HYBRID_LEASED",
                                        "tasks.lease-duration-seconds=30",
                                        "tasks.lease-renew-seconds=10",
                                        "tasks.worker.max-handler-runtime-ms=240000"
                                },
                                "tasks.mode=KAFKA_ONLY_B2"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                    Throwable rootCause = rootCauseOf(context.getStartupFailure());
                    assertThat(rootCause).isInstanceOf(BindValidationException.class);
                    assertThat(rootCause.getMessage()).contains(WorkerProperties.UNSUPPORTED_B2_MESSAGE);
                });
    }

    @Test
    void failsBindingWhenMaxHandlerRuntimeExceedsKafkaPollIntervalBudget() {
        contextRunner.withPropertyValues(validPropertiesWithout(
                        "tasks.worker.max-handler-runtime-ms=240000",
                        "tasks.worker.max-handler-runtime-ms=240001"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenKafkaMaxPollIntervalIsMissing() {
        contextRunner.withPropertyValues(validPropertiesWithout("tasks.kafka.max-poll-interval-ms=300000"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenKafkaMaxPollRecordsIsMissingInHybridMode() {
        contextRunner.withPropertyValues(validPropertiesWithout("tasks.kafka.max-poll-records=1"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenKafkaMaxPollRecordsIsNotOneInHybridMode() {
        contextRunner.withPropertyValues(validPropertiesWithout(
                        "tasks.kafka.max-poll-records=1",
                        "tasks.kafka.max-poll-records=10"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenLeaseRenewIntervalIsNotShorterThanLeaseDuration() {
        contextRunner.withPropertyValues(validPropertiesWithout(
                        "tasks.lease-renew-seconds=10",
                        "tasks.lease-renew-seconds=30"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenRetryBackoffMaxIsBelowBase() {
        contextRunner.withPropertyValues(validPropertiesWithout(
                        "tasks.retry.backoff-max-ms=60000",
                        "tasks.retry.backoff-max-ms=999"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void failsBindingWhenRetryJitterIsEnabledForCurrentPhase() {
        contextRunner.withPropertyValues(validPropertiesWithout(
                        "tasks.retry.backoff-jitter-enabled=false",
                        "tasks.retry.backoff-jitter-enabled=true"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class);
                });
    }

    @Test
    void bindsWorkerRuntimeAndRetrySettingsWhenConfigurationIsValid() {
        contextRunner.withPropertyValues(validProperties())
                .run(context -> {
                    assertThat(context).hasNotFailed();

                    WorkerProperties properties = context.getBean(WorkerProperties.class);
                    assertThat(properties.getWorker().getMaxHandlerRuntimeMs()).isEqualTo(240000);
                    assertThat(properties.getRetry().getBackoffBaseMs()).isEqualTo(1000);
                    assertThat(properties.getRetry().getBackoffMultiplier()).isEqualTo(2.0);
                    assertThat(properties.getRetry().getBackoffMaxMs()).isEqualTo(60000);
                    assertThat(properties.getRetry().getBackoffJitterEnabled()).isFalse();
                });
    }

    private String[] validProperties() {
        return new String[] {
                "tasks.mode=HYBRID_LEASED",
                "tasks.lease-duration-seconds=30",
                "tasks.lease-renew-seconds=10",
                "tasks.max-retries-default=5",
                "tasks.kafka.max-poll-records=1",
                "tasks.kafka.max-poll-interval-ms=300000",
                "tasks.worker.max-handler-runtime-ms=240000",
                "tasks.retry.backoff-base-ms=1000",
                "tasks.retry.backoff-multiplier=2.0",
                "tasks.retry.backoff-max-ms=60000",
                "tasks.retry.backoff-jitter-enabled=false"
        };
    }

    private String[] validPropertiesWithout(String... removedProperties) {
        return validPropertiesWithout(removedProperties, null);
    }

    private String[] validPropertiesWithout(String removedProperty, String replacementProperty) {
        return validPropertiesWithout(new String[] {removedProperty}, replacementProperty);
    }

    private String[] validPropertiesWithout(String[] removedProperties, String replacementProperty) {
        List<String> properties = new java.util.ArrayList<>();
        for (String property : validProperties()) {
            if (!java.util.Arrays.asList(removedProperties).contains(property)) {
                properties.add(property);
            }
        }
        if (replacementProperty != null) {
            properties.add(replacementProperty);
        }
        return properties.toArray(String[]::new);
    }

    private Throwable rootCauseOf(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(WorkerProperties.class)
    static class TestConfiguration {
    }
}
