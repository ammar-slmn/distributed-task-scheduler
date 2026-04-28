package dev.ammarsalman.tasks.worker.execution;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.handler.InvalidTaskContractException;
import dev.ammarsalman.tasks.worker.handler.TaskHandler;
import dev.ammarsalman.tasks.worker.handler.TaskHandlerRegistry;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class BaselineB2TaskExecutionRunner {

    private static final String HANDLER_RUNTIME_EXCEEDED = "task execution exceeded tasks.worker.max-handler-runtime-ms";

    private final TaskHandlerRegistry taskHandlerRegistry;
    private final ExecutorService taskHandlerExecutor;
    private final WorkerProperties workerProperties;

    public BaselineB2TaskExecutionRunner(
            TaskHandlerRegistry taskHandlerRegistry,
            ExecutorService taskHandlerExecutor,
            WorkerProperties workerProperties
    ) {
        this.taskHandlerRegistry = taskHandlerRegistry;
        this.taskHandlerExecutor = taskHandlerExecutor;
        this.workerProperties = workerProperties;
    }

    TaskExecutionOutcome execute(WorkerTaskRecord task) throws InterruptedException {
        TaskHandler handler = taskHandlerRegistry.find(task.taskType()).orElse(null);
        if (handler == null) {
            return TaskExecutionOutcome.invalidContract("Unsupported task_type: " + task.taskType());
        }

        Future<JsonNode> executionFuture = taskHandlerExecutor.submit(() -> handler.execute(task.payload()));
        try {
            return awaitExecutionResult(executionFuture);
        } catch (InterruptedException exception) {
            executionFuture.cancel(true);
            throw exception;
        }
    }

    private TaskExecutionOutcome awaitExecutionResult(Future<JsonNode> executionFuture) throws InterruptedException {
        try {
            JsonNode result = executionFuture.get(workerProperties.getWorker().getMaxHandlerRuntimeMs(), TimeUnit.MILLISECONDS);
            return TaskExecutionOutcome.success(result);
        } catch (TimeoutException exception) {
            executionFuture.cancel(true);
            return TaskExecutionOutcome.invalidContract(HANDLER_RUNTIME_EXCEEDED);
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
            return TaskExecutionOutcome.retryableFailure("task execution was cancelled");
        }
    }

    private String formatFailureMessage(Throwable failure) {
        if (failure.getMessage() == null || failure.getMessage().isBlank()) {
            return failure.getClass().getSimpleName();
        }

        return failure.getClass().getSimpleName() + ": " + failure.getMessage();
    }
}
