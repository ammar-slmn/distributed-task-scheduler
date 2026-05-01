package dev.ammarsalman.tasks.worker.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.worker.consumer.ReadyTaskExecutionConsumer;
import dev.ammarsalman.tasks.worker.execution.HybridLeasedWorkerExecutionStrategy;
import dev.ammarsalman.tasks.worker.execution.TaskExecutionRunner;
import dev.ammarsalman.tasks.worker.execution.WorkerExecutionService;
import dev.ammarsalman.tasks.worker.execution.WorkerModeExecutionStrategy;
import dev.ammarsalman.tasks.worker.execution.WorkerTaskClassifier;
import dev.ammarsalman.tasks.worker.finalise.WorkerOutcomeHandler;
import dev.ammarsalman.tasks.worker.handler.TaskHandlerRegistry;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.lease.HybridLeaseManager;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.util.concurrent.ExecutorService;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

class HybridLeasedWorkerConfigurationUnitTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestConfiguration.class, HybridLeasedWorkerConfiguration.class);

    @Test
    void registersHybridRuntimeBeansWhenModeIsHybridLeased() {
        contextRunner.withPropertyValues(validProperties("tasks.mode=HYBRID_LEASED"))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(HybridLeaseManager.class);
                    assertThat(context).hasSingleBean(TaskExecutionRunner.class);
                    assertThat(context).hasSingleBean(WorkerOutcomeHandler.class);
                    assertThat(context).hasSingleBean(HybridLeasedWorkerExecutionStrategy.class);
                    assertThat(context).hasSingleBean(WorkerExecutionService.class);
                    assertThat(context).hasSingleBean(ReadyTaskExecutionConsumer.class);
                    assertThat(context.getBean(WorkerModeExecutionStrategy.class))
                            .isSameAs(context.getBean(HybridLeasedWorkerExecutionStrategy.class));
                });
    }

    @Test
    void doesNotRegisterHybridRuntimeBeansWhenHybridModePropertyIsAbsent() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(HybridLeaseManager.class);
            assertThat(context).doesNotHaveBean(TaskExecutionRunner.class);
            assertThat(context).doesNotHaveBean(WorkerOutcomeHandler.class);
            assertThat(context).doesNotHaveBean(HybridLeasedWorkerExecutionStrategy.class);
            assertThat(context).doesNotHaveBean(WorkerModeExecutionStrategy.class);
            assertThat(context).doesNotHaveBean(WorkerExecutionService.class);
            assertThat(context).doesNotHaveBean(ReadyTaskExecutionConsumer.class);
        });
    }

    private String[] validProperties(String modeProperty) {
        return new String[] {modeProperty};
    }

    @Configuration(proxyBeanMethods = false)
    static class TestConfiguration {

        @Bean
        WorkerProperties workerProperties(Environment environment) {
            WorkerProperties workerProperties = new WorkerProperties();
            String configuredMode = environment.getProperty("tasks.mode");
            if (configuredMode != null) {
                workerProperties.setMode(ExecutionMode.valueOf(configuredMode));
            }
            workerProperties.setLeaseDurationSeconds(30);
            workerProperties.setLeaseRenewSeconds(10);
            workerProperties.setMaxRetriesDefault(5);
            workerProperties.getWorker().setMaxHandlerRuntimeMs(240000);
            return workerProperties;
        }

        @Bean
        WorkerTaskRepository workerTaskRepository() {
            return mock(WorkerTaskRepository.class);
        }

        @Bean
        WorkerTaskClassifier workerTaskClassifier() {
            return mock(WorkerTaskClassifier.class);
        }

        @Bean
        WorkerMetrics workerMetrics(WorkerProperties workerProperties) {
            return new WorkerMetrics(new SimpleMeterRegistry(), workerProperties);
        }

        @Bean
        WorkerRuntimeSideEffectPublisher workerRuntimeSideEffectPublisher() {
            return mock(WorkerRuntimeSideEffectPublisher.class);
        }

        @Bean
        TaskHandlerRegistry taskHandlerRegistry() {
            return mock(TaskHandlerRegistry.class);
        }

        @Bean
        RetryBackoffCalculator retryBackoffCalculator() {
            return mock(RetryBackoffCalculator.class);
        }

        @Bean(destroyMethod = "shutdownNow")
        ExecutorService taskHandlerExecutor() {
            return mock(ExecutorService.class);
        }

        @Bean
        Clock clock() {
            return Clock.systemUTC();
        }

        @Bean
        String workerIdentity() {
            return "worker-test";
        }
    }
}
