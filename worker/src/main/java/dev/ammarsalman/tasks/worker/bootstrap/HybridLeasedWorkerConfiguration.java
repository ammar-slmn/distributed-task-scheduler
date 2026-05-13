package dev.ammarsalman.tasks.worker.bootstrap;

import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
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
import java.time.Clock;
import java.util.concurrent.ExecutorService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConditionalOnProperty(prefix = "tasks", name = "mode", havingValue = "HYBRID_LEASED")
public class HybridLeasedWorkerConfiguration {

    @Bean
    public HybridLeaseManager hybridLeaseManager(
            WorkerTaskRepository workerTaskRepository,
            WorkerProperties workerProperties,
            String workerIdentity
    ) {
        return new HybridLeaseManager(workerTaskRepository, workerProperties, workerIdentity);
    }

    @Bean
    public TaskExecutionRunner taskExecutionRunner(
            TaskHandlerRegistry taskHandlerRegistry,
            ExecutorService taskHandlerExecutor,
            WorkerProperties workerProperties,
            HybridLeaseManager hybridLeaseManager,
            Clock clock
    ) {
        return new TaskExecutionRunner(taskHandlerRegistry, taskHandlerExecutor, workerProperties, hybridLeaseManager, clock);
    }

    @Bean
    public WorkerOutcomeHandler workerOutcomeHandler(
            WorkerTaskRepository workerTaskRepository,
            WorkerTaskClassifier workerTaskClassifier,
            WorkerRuntimeSideEffectPublisher workerRuntimeSideEffectPublisher,
            RetryBackoffCalculator retryBackoffCalculator,
            HybridLeaseManager hybridLeaseManager,
            WorkerMetrics workerMetrics
    ) {
        return new WorkerOutcomeHandler(
                workerTaskRepository,
                workerTaskClassifier,
                workerRuntimeSideEffectPublisher,
                retryBackoffCalculator,
                hybridLeaseManager,
                workerMetrics);
    }

    @Bean
    public HybridLeasedWorkerExecutionStrategy hybridLeasedWorkerExecutionStrategy(
            WorkerTaskClassifier workerTaskClassifier,
            HybridLeaseManager hybridLeaseManager,
            WorkerRuntimeSideEffectPublisher workerRuntimeSideEffectPublisher,
            TaskExecutionRunner taskExecutionRunner,
            WorkerOutcomeHandler workerOutcomeHandler,
            WorkerMetrics workerMetrics
    ) {
        return new HybridLeasedWorkerExecutionStrategy(
                workerTaskClassifier,
                hybridLeaseManager,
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
