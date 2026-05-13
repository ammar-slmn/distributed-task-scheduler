package dev.ammarsalman.tasks.worker.bootstrap;

import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.consumer.ReadyTaskExecutionConsumer;
import dev.ammarsalman.tasks.worker.execution.BaselineB2TaskExecutionRunner;
import dev.ammarsalman.tasks.worker.execution.BaselineB2WorkerExecutionStrategy;
import dev.ammarsalman.tasks.worker.execution.WorkerExecutionService;
import dev.ammarsalman.tasks.worker.execution.WorkerModeExecutionStrategy;
import dev.ammarsalman.tasks.worker.execution.WorkerTaskClassifier;
import dev.ammarsalman.tasks.worker.finalise.BaselineB2WorkerOutcomeHandler;
import dev.ammarsalman.tasks.worker.handler.TaskHandlerRegistry;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import java.util.concurrent.ExecutorService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConditionalOnProperty(prefix = "tasks", name = "mode", havingValue = "KAFKA_ONLY_B2")
public class BaselineB2WorkerConfiguration {

    @Bean
    public BaselineB2TaskExecutionRunner baselineB2TaskExecutionRunner(
            TaskHandlerRegistry taskHandlerRegistry,
            ExecutorService taskHandlerExecutor,
            WorkerProperties workerProperties
    ) {
        return new BaselineB2TaskExecutionRunner(taskHandlerRegistry, taskHandlerExecutor, workerProperties);
    }

    @Bean
    public BaselineB2WorkerOutcomeHandler baselineB2WorkerOutcomeHandler(
            WorkerTaskRepository workerTaskRepository,
            WorkerTaskClassifier workerTaskClassifier,
            WorkerRuntimeSideEffectPublisher workerRuntimeSideEffectPublisher,
            RetryBackoffCalculator retryBackoffCalculator,
            WorkerMetrics workerMetrics
    ) {
        return new BaselineB2WorkerOutcomeHandler(
                workerTaskRepository,
                workerTaskClassifier,
                workerRuntimeSideEffectPublisher,
                retryBackoffCalculator,
                workerMetrics);
    }

    @Bean
    public BaselineB2WorkerExecutionStrategy baselineB2WorkerExecutionStrategy(
            WorkerTaskClassifier workerTaskClassifier,
            WorkerTaskRepository workerTaskRepository,
            WorkerRuntimeSideEffectPublisher workerRuntimeSideEffectPublisher,
            BaselineB2TaskExecutionRunner taskExecutionRunner,
            BaselineB2WorkerOutcomeHandler workerOutcomeHandler,
            WorkerMetrics workerMetrics
    ) {
        return new BaselineB2WorkerExecutionStrategy(
                workerTaskClassifier,
                workerTaskRepository,
                workerRuntimeSideEffectPublisher,
                taskExecutionRunner,
                workerOutcomeHandler,
                workerMetrics);
    }

    @Bean
    public WorkerExecutionService workerExecutionService(WorkerModeExecutionStrategy workerModeExecutionStrategy) {
        return new WorkerExecutionService(workerModeExecutionStrategy);
    }

    @Bean
    public ReadyTaskExecutionConsumer readyTaskExecutionConsumer(WorkerExecutionService workerExecutionService, WorkerMetrics workerMetrics) {
        return new ReadyTaskExecutionConsumer(workerExecutionService, workerMetrics);
    }
}
