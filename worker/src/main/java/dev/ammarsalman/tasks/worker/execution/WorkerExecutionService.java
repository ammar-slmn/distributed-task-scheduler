package dev.ammarsalman.tasks.worker.execution;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.handler.InvalidTaskContractException;
import dev.ammarsalman.tasks.worker.handler.TaskHandler;
import dev.ammarsalman.tasks.worker.handler.TaskHandlerRegistry;
import dev.ammarsalman.tasks.worker.kafka.WorkerTaskDlqPublisher;
import dev.ammarsalman.tasks.worker.kafka.WorkerTaskEventPublisher;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(prefix = "tasks.worker.smoke", name = "enabled", havingValue = "false", matchIfMissing = true)
public class WorkerExecutionService {

    private static final Logger LOGGER = LoggerFactory.getLogger(WorkerExecutionService.class);
    private static final String WORKER_SOURCE = "worker";

    private final WorkerTaskRepository workerTaskRepository;
    private final TaskHandlerRegistry taskHandlerRegistry;
    private final WorkerTaskEventPublisher workerTaskEventPublisher;
    private final WorkerTaskDlqPublisher workerTaskDlqPublisher;
    private final WorkerProperties workerProperties;
    private final RetryBackoffCalculator retryBackoffCalculator;
    private final ExecutorService taskHandlerExecutor;
    private final Clock clock;
    private final String workerIdentity;

    public WorkerExecutionService(
            WorkerTaskRepository workerTaskRepository,
            TaskHandlerRegistry taskHandlerRegistry,
            WorkerTaskEventPublisher workerTaskEventPublisher,
            WorkerTaskDlqPublisher workerTaskDlqPublisher,
            WorkerProperties workerProperties,
            RetryBackoffCalculator retryBackoffCalculator,
            ExecutorService taskHandlerExecutor,
            Clock clock,
            String workerIdentity
    ) {
        this.workerTaskRepository = workerTaskRepository;
        this.taskHandlerRegistry = taskHandlerRegistry;
        this.workerTaskEventPublisher = workerTaskEventPublisher;
        this.workerTaskDlqPublisher = workerTaskDlqPublisher;
        this.workerProperties = workerProperties;
        this.retryBackoffCalculator = retryBackoffCalculator;
        this.taskHandlerExecutor = taskHandlerExecutor;
        this.clock = clock;
        this.workerIdentity = workerIdentity;
    }

    public void process(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        Optional<WorkerTaskRecord> task = workerTaskRepository.findById(message.taskId());
        if (task.isEmpty()) {
            logTemporaryNoAck(message.taskId(), "missing authoritative row");
            return;
        }

        WorkerTaskRecord currentTask = task.get();
        if (handlePreAcquireClassification(currentTask, acknowledgment)) {
            return;
        }

        Optional<WorkerTaskRecord> acquiredTask = workerTaskRepository.acquireForExecution(
                message.taskId(),
                workerIdentity,
                workerProperties.getLeaseDurationSeconds());

        if (acquiredTask.isEmpty()) {
            reclassifyAfterGuardMiss(message.taskId(), acknowledgment, "guarded acquire affected 0 rows");
            return;
        }

        publishEventBestEffort(eventMessage(EventType.TASK_RUNNING, acquiredTask.get(), TaskStatus.RUNNING));

        TaskHandler handler = taskHandlerRegistry.find(acquiredTask.get().taskType()).orElse(null);
        if (handler == null) {
            publishFailureEventBestEffort(acquiredTask.get());
            transitionInvalidContractTaskToDead(acquiredTask.get(), "Unsupported task_type: " + acquiredTask.get().taskType(), acknowledgment);
            return;
        }

        Future<JsonNode> executionFuture = taskHandlerExecutor.submit(() -> handler.execute(acquiredTask.get().payload()));

        try {
            JsonNode result = awaitExecutionResult(acquiredTask.get(), executionFuture, acknowledgment);
            if (result == null) {
                return;
            }

            Optional<WorkerTaskRecord> succeededTask = workerTaskRepository.finalizeSuccess(acquiredTask.get().id(), workerIdentity, result);
            if (succeededTask.isEmpty()) {
                reclassifyAfterGuardMiss(acquiredTask.get().id(), acknowledgment, "guarded success finalise affected 0 rows");
                return;
            }

            publishEventBestEffort(eventMessage(EventType.TASK_SUCCEEDED, succeededTask.get(), TaskStatus.SUCCEEDED));
            acknowledgment.acknowledge();
        } catch (InterruptedException exception) {
            executionFuture.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while executing ready task", exception);
        }
    }

    private JsonNode awaitExecutionResult(WorkerTaskRecord task, Future<JsonNode> executionFuture, Acknowledgment acknowledgment) throws InterruptedException {
        long renewIntervalMillis = TimeUnit.SECONDS.toMillis(workerProperties.getLeaseRenewSeconds());
        Instant deadline = clock.instant().plusMillis(workerProperties.getWorker().getMaxHandlerRuntimeMs());

        while (true) {
            long remainingMillis = deadline.toEpochMilli() - clock.instant().toEpochMilli();
            if (remainingMillis <= 0) {
                executionFuture.cancel(true);
                publishFailureEventBestEffort(task);
                transitionInvalidContractTaskToDead(task, "task execution exceeded tasks.worker.max-handler-runtime-ms", acknowledgment);
                return null;
            }

            try {
                return executionFuture.get(Math.max(1L, Math.min(renewIntervalMillis, remainingMillis)), TimeUnit.MILLISECONDS);
            } catch (TimeoutException exception) {
                if (!clock.instant().isBefore(deadline)) {
                    executionFuture.cancel(true);
                    publishFailureEventBestEffort(task);
                    transitionInvalidContractTaskToDead(task, "task execution exceeded tasks.worker.max-handler-runtime-ms", acknowledgment);
                    return null;
                }

                Optional<WorkerTaskRecord> renewedTask = workerTaskRepository.renewLease(
                        task.id(),
                        workerIdentity,
                        workerProperties.getLeaseDurationSeconds());

                if (renewedTask.isEmpty()) {
                    executionFuture.cancel(true);
                    LOGGER.warn("Worker lost lease authority during execution for taskId={}", task.id());
                    return null;
                }
            } catch (ExecutionException exception) {
                Throwable cause = exception.getCause();
                if (cause instanceof InvalidTaskContractException invalidTaskContractException) {
                    publishFailureEventBestEffort(task);
                    transitionInvalidContractTaskToDead(task, invalidTaskContractException.getMessage(), acknowledgment);
                    return null;
                }

                if (cause instanceof InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    throw interruptedException;
                }

                handleExecutionFailure(task, cause, acknowledgment);
                return null;
            } catch (CancellationException exception) {
                return null;
            }
        }
    }

    private void transitionInvalidContractTaskToDead(WorkerTaskRecord task, String lastError, Acknowledgment acknowledgment) {
        Optional<WorkerTaskRecord> deadTask = workerTaskRepository.transitionToDead(task.id(), workerIdentity, DeadReason.UNKNOWN, lastError);
        if (deadTask.isEmpty()) {
            LOGGER.warn("Worker lost authority before invalid-contract dead transition for taskId={}", task.id());
            return;
        }

        publishEventBestEffort(eventMessage(EventType.TASK_DEAD, deadTask.get(), TaskStatus.DEAD));
        publishDlq(deadTask.get());

        if (acknowledgment != null) {
            acknowledgment.acknowledge();
        }
    }

    private void handleDeadRedelivery(WorkerTaskRecord task, Acknowledgment acknowledgment) {
        if (task.deadReason() == DeadReason.CANCELLED) {
            acknowledgeConclusiveNonRunnable(task.id(), acknowledgment, "already dead due to cancellation");
            return;
        }

        publishDlq(task);
        acknowledgment.acknowledge();
    }

    private void publishDlq(WorkerTaskRecord task) {
        workerTaskDlqPublisher.publish(new TaskDlqMessage(
                task.id(),
                task.taskType(),
                task.deadReason(),
                task.lastError(),
                task.attempts(),
                task.maxRetries(),
                task.correlationId(),
                clock.instant()));
    }

    private void handleExecutionFailure(WorkerTaskRecord task, Throwable failure, Acknowledgment acknowledgment) {
        publishFailureEventBestEffort(task);

        String lastError = formatFailureMessage(failure);
        if (task.attempts() < task.maxRetries()) {
            long backoffMs = retryBackoffCalculator.calculateDelay(task.attempts()).toMillis();
            Optional<WorkerTaskRecord> retryingTask = workerTaskRepository.transitionToRetrying(task.id(), workerIdentity, backoffMs, lastError);
            if (retryingTask.isEmpty()) {
                LOGGER.warn("Worker lost authority before retry transition for taskId={}", task.id());
                return;
            }

            publishEventBestEffort(eventMessage(EventType.TASK_RETRYING, retryingTask.get(), TaskStatus.RETRYING));
            acknowledgment.acknowledge();
            return;
        }

        Optional<WorkerTaskRecord> deadTask = workerTaskRepository.transitionToDead(task.id(), workerIdentity, DeadReason.MAX_RETRIES_EXCEEDED, lastError);
        if (deadTask.isEmpty()) {
            LOGGER.warn("Worker lost authority before exhausted dead transition for taskId={}", task.id());
            return;
        }

        publishEventBestEffort(eventMessage(EventType.TASK_DEAD, deadTask.get(), TaskStatus.DEAD));
        publishDlq(deadTask.get());
        acknowledgment.acknowledge();
    }

    private String formatFailureMessage(Throwable failure) {
        if (failure.getMessage() == null || failure.getMessage().isBlank()) {
            return failure.getClass().getSimpleName();
        }

        return failure.getClass().getSimpleName() + ": " + failure.getMessage();
    }

    private void acknowledgeConclusiveNonRunnable(long taskId, Acknowledgment acknowledgment, String reason) {
        LOGGER.info("Acknowledging conclusively non-runnable ready record: taskId={}, reason={}", taskId, reason);
        acknowledgment.acknowledge();
    }

    private void reclassifyAfterGuardMiss(long taskId, Acknowledgment acknowledgment, String guardDescription) {
        Optional<WorkerTaskRecord> reloadedTask = workerTaskRepository.findById(taskId);
        if (reloadedTask.isEmpty()) {
            logTemporaryNoAck(taskId, guardDescription + "; authoritative row is missing");
            return;
        }

        if (handlePreAcquireClassification(reloadedTask.get(), acknowledgment)) {
            return;
        }

        logTemporaryNoAck(taskId, guardDescription + "; authoritative row is still temporarily non-conclusive");
    }

    private void logTemporaryNoAck(long taskId, String reason) {
        LOGGER.info("Leaving ready record unacknowledged pending authoritative progress: taskId={}, reason={}", taskId, reason);
    }

    private boolean handlePreAcquireClassification(WorkerTaskRecord currentTask, Acknowledgment acknowledgment) {
        if (currentTask.status() == TaskStatus.SUCCEEDED) {
            acknowledgeConclusiveNonRunnable(currentTask.id(), acknowledgment, "already succeeded");
            return true;
        }

        if (currentTask.status() == TaskStatus.DEAD) {
            handleDeadRedelivery(currentTask, acknowledgment);
            return true;
        }

        if (currentTask.status() == TaskStatus.RUNNING) {
            logTemporaryNoAck(currentTask.id(), currentTask.leaseActive()
                    ? "authoritative row is RUNNING under an active lease"
                    : "authoritative row remains RUNNING and is owned by recovery, not ready-consumer ack");
            return true;
        }

        if ((currentTask.status() == TaskStatus.QUEUED || currentTask.status() == TaskStatus.RETRYING) && !currentTask.dueNow()) {
            acknowledgeConclusiveNonRunnable(currentTask.id(), acknowledgment, "task is not due yet");
            return true;
        }

        if (currentTask.leaseActive()) {
            logTemporaryNoAck(currentTask.id(), "authoritative row has an active lease");
            return true;
        }

        if (isExhausted(currentTask)) {
            acknowledgeConclusiveNonRunnable(currentTask.id(), acknowledgment, "task has exhausted retry budget");
            return true;
        }

        return false;
    }

    private boolean isExhausted(WorkerTaskRecord task) {
        return (task.status() == TaskStatus.QUEUED || task.status() == TaskStatus.RETRYING)
                && task.attempts() >= task.maxRetries();
    }

    private void publishEventBestEffort(TaskEventMessage message) {
        try {
            workerTaskEventPublisher.publish(message);
        } catch (RuntimeException exception) {
            LOGGER.warn("Worker task event publish failed: taskId={}, eventType={}", message.taskId(), message.eventType(), exception);
        }
    }

    private void publishFailureEventBestEffort(WorkerTaskRecord task) {
        publishEventBestEffort(eventMessage(EventType.TASK_FAILED, task, TaskStatus.RUNNING));
    }

    private TaskEventMessage eventMessage(EventType eventType, WorkerTaskRecord task, TaskStatus status) {
        return new TaskEventMessage(
                UUID.randomUUID().toString(),
                eventType,
                task.id(),
                status,
                task.attempts(),
                task.correlationId(),
                WORKER_SOURCE,
                clock.instant());
    }
}
