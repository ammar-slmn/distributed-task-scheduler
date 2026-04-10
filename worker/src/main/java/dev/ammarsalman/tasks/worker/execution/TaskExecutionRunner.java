package dev.ammarsalman.tasks.worker.execution;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.handler.InvalidTaskContractException;
import dev.ammarsalman.tasks.worker.handler.TaskHandler;
import dev.ammarsalman.tasks.worker.handler.TaskHandlerRegistry;
import dev.ammarsalman.tasks.worker.lease.HybridLeaseManager;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class TaskExecutionRunner {

    private static final Logger LOGGER = LoggerFactory.getLogger(TaskExecutionRunner.class);
    private static final String HANDLER_RUNTIME_EXCEEDED = "task execution exceeded tasks.worker.max-handler-runtime-ms";

    private final TaskHandlerRegistry taskHandlerRegistry;
    private final ExecutorService taskHandlerExecutor;
    private final WorkerProperties workerProperties;
    private final HybridLeaseManager hybridLeaseManager;
    private final Clock clock;

    public TaskExecutionRunner(
            TaskHandlerRegistry taskHandlerRegistry,
            ExecutorService taskHandlerExecutor,
            WorkerProperties workerProperties,
            HybridLeaseManager hybridLeaseManager,
            Clock clock
    ) {
        this.taskHandlerRegistry = taskHandlerRegistry;
        this.taskHandlerExecutor = taskHandlerExecutor;
        this.workerProperties = workerProperties;
        this.hybridLeaseManager = hybridLeaseManager;
        this.clock = clock;
    }

    TaskExecutionOutcome execute(WorkerTaskRecord task) throws InterruptedException {
        TaskHandler handler = taskHandlerRegistry.find(task.taskType()).orElse(null);
        if (handler == null) {
            return TaskExecutionOutcome.invalidContract("Unsupported task_type: " + task.taskType());
        }

        Future<JsonNode> executionFuture = taskHandlerExecutor.submit(() -> handler.execute(task.payload()));
        try {
            return awaitExecutionResult(task, executionFuture);
        } catch (InterruptedException exception) {
            executionFuture.cancel(true);
            throw exception;
        }
    }

    private TaskExecutionOutcome awaitExecutionResult(WorkerTaskRecord task, Future<JsonNode> executionFuture) throws InterruptedException {
        long renewIntervalMillis = TimeUnit.SECONDS.toMillis(workerProperties.getLeaseRenewSeconds());
        Instant deadline = clock.instant().plusMillis(workerProperties.getWorker().getMaxHandlerRuntimeMs());

        while (true) {
            long remainingMillis = deadline.toEpochMilli() - clock.instant().toEpochMilli();
            if (remainingMillis <= 0) {
                executionFuture.cancel(true);
                return TaskExecutionOutcome.invalidContract(HANDLER_RUNTIME_EXCEEDED);
            }

            try {
                JsonNode result = executionFuture.get(Math.max(1L, Math.min(renewIntervalMillis, remainingMillis)), TimeUnit.MILLISECONDS);
                return TaskExecutionOutcome.success(result);
            } catch (TimeoutException exception) {
                if (!clock.instant().isBefore(deadline)) {
                    executionFuture.cancel(true);
                    return TaskExecutionOutcome.invalidContract(HANDLER_RUNTIME_EXCEEDED);
                }

                Optional<WorkerTaskRecord> renewedTask = hybridLeaseManager.renew(task.id());
                if (renewedTask.isEmpty()) {
                    executionFuture.cancel(true);
                    LOGGER.warn("Worker lost lease authority during execution for taskId={}", task.id());
                    return TaskExecutionOutcome.leaseLost();
                }
            } catch (ExecutionException exception) {
                Throwable cause = exception.getCause();
                if (cause instanceof InvalidTaskContractException invalidTaskContractException) {
                    return TaskExecutionOutcome.invalidContract(invalidTaskContractException.getMessage());
                }

                if (cause instanceof InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    throw interruptedException;
                }

                return TaskExecutionOutcome.retryableFailure(formatFailureMessage(cause));
            } catch (CancellationException exception) {
                return TaskExecutionOutcome.leaseLost();
            }
        }
    }

    private String formatFailureMessage(Throwable failure) {
        if (failure.getMessage() == null || failure.getMessage().isBlank()) {
            return failure.getClass().getSimpleName();
        }

        return failure.getClass().getSimpleName() + ": " + failure.getMessage();
    }
}
