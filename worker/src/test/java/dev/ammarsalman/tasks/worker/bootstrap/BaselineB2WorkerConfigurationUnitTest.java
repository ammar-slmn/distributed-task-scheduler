package dev.ammarsalman.tasks.worker.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.consumer.ReadyTaskExecutionConsumer;
import dev.ammarsalman.tasks.worker.execution.BaselineB2TaskExecutionRunner;
import dev.ammarsalman.tasks.worker.execution.BaselineB2WorkerExecutionStrategy;
import dev.ammarsalman.tasks.worker.execution.HybridLeasedWorkerExecutionStrategy;
import dev.ammarsalman.tasks.worker.execution.WorkerExecutionService;
import dev.ammarsalman.tasks.worker.execution.WorkerModeExecutionStrategy;
import dev.ammarsalman.tasks.worker.execution.WorkerTaskClassifier;
import dev.ammarsalman.tasks.worker.finalise.BaselineB2WorkerOutcomeHandler;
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

class BaselineB2WorkerConfigurationUnitTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestConfiguration.class, BaselineB2WorkerConfiguration.class);

    @Test
    void registersB2RuntimeBeansWhenModeIsKafkaOnlyB2() {
        contextRunner.withPropertyValues("tasks.mode=KAFKA_ONLY_B2")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(BaselineB2TaskExecutionRunner.class);
                    assertThat(context).hasSingleBean(BaselineB2WorkerOutcomeHandler.class);
                    assertThat(context).hasSingleBean(BaselineB2WorkerExecutionStrategy.class);
                    assertThat(context).hasSingleBean(WorkerExecutionService.class);
                    assertThat(context).hasSingleBean(ReadyTaskExecutionConsumer.class);
                    assertThat(context).doesNotHaveBean(HybridLeaseManager.class);
                    assertThat(context).doesNotHaveBean(HybridLeasedWorkerExecutionStrategy.class);
                    assertThat(context.getBean(WorkerModeExecutionStrategy.class))
                            .isSameAs(context.getBean(BaselineB2WorkerExecutionStrategy.class));
                });
    }

    @Test
    void doesNotRegisterB2RuntimeBeansWhenB2ModePropertyIsAbsent() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(BaselineB2TaskExecutionRunner.class);
            assertThat(context).doesNotHaveBean(BaselineB2WorkerOutcomeHandler.class);
            assertThat(context).doesNotHaveBean(BaselineB2WorkerExecutionStrategy.class);
            assertThat(context).doesNotHaveBean(WorkerModeExecutionStrategy.class);
            assertThat(context).doesNotHaveBean(WorkerExecutionService.class);
            assertThat(context).doesNotHaveBean(ReadyTaskExecutionConsumer.class);
        });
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
    }
}
