package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.observability.ObservabilityEvents;
import dev.ammarsalman.tasks.worker.finalise.BaselineB2WorkerOutcomeHandler;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import java.time.Duration;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.Acknowledgment;

public class BaselineB2WorkerExecutionStrategy implements WorkerModeExecutionStrategy {

    private static final Logger LOGGER = LoggerFactory.getLogger(BaselineB2WorkerExecutionStrategy.class);

    private final WorkerTaskClassifier workerTaskClassifier;
    private final WorkerTaskRepository workerTaskRepository;
    private final WorkerRuntimeSideEffectPublisher sideEffectPublisher;
    private final BaselineB2TaskExecutionRunner taskExecutionRunner;
    private final BaselineB2WorkerOutcomeHandler workerOutcomeHandler;
    private final WorkerMetrics workerMetrics;

    public BaselineB2WorkerExecutionStrategy(
            WorkerTaskClassifier workerTaskClassifier,
            WorkerTaskRepository workerTaskRepository,
            WorkerRuntimeSideEffectPublisher sideEffectPublisher,
            BaselineB2TaskExecutionRunner taskExecutionRunner,
            BaselineB2WorkerOutcomeHandler workerOutcomeHandler,
            WorkerMetrics workerMetrics
    ) {
        this.workerTaskClassifier = workerTaskClassifier;
        this.workerTaskRepository = workerTaskRepository;
        this.sideEffectPublisher = sideEffectPublisher;
        this.taskExecutionRunner = taskExecutionRunner;
        this.workerOutcomeHandler = workerOutcomeHandler;
        this.workerMetrics = workerMetrics;
    }

    @Override
    public void process(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        WorkerRecordDecision initialDecision = workerTaskClassifier.loadAndClassify(message.taskId());
        Optional<WorkerTaskRecord> executableTask = executableTaskFromDecision(initialDecision, message.taskId(), acknowledgment);
        if (executableTask.isEmpty()) {
            return;
        }

        sideEffectPublisher.publishRunningBestEffort(executableTask.get());

        long startNanos = System.nanoTime();
        try {
            LOGGER.info("event={}, service=worker, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, task_type={}, attempt={}",
                    ObservabilityEvents.TASK_EXECUTION_STARTED,
                    workerMetrics.mode(),
                    workerMetrics.experimentRunId(),
                    executableTask.get().id(),
                    executableTask.get().correlationId(),
                    executableTask.get().taskType(),
                    executableTask.get().attempts());
            TaskExecutionOutcome executionOutcome = taskExecutionRunner.execute(executableTask.get());
            workerMetrics.recordExecution(executableTask.get(), elapsedSince(startNanos), executionOutcome.kind().name());
            LOGGER.info("event={}, service=worker, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, task_type={}, outcome={}, duration_ms={}",
                    executionOutcome.kind() == TaskExecutionOutcome.Kind.SUCCESS ? ObservabilityEvents.TASK_EXECUTION_SUCCEEDED : ObservabilityEvents.TASK_EXECUTION_FAILED,
                    workerMetrics.mode(),
                    workerMetrics.experimentRunId(),
                    executableTask.get().id(),
                    executableTask.get().correlationId(),
                    executableTask.get().taskType(),
                    executionOutcome.kind(),
                    elapsedSince(startNanos).toMillis());
            WorkerProcessingDecision processingDecision = workerOutcomeHandler.handle(executableTask.get(), executionOutcome);
            applyProcessingDecision(executableTask.get().id(), processingDecision, acknowledgment);
        } catch (InterruptedException exception) {
            workerMetrics.recordExecutionInterrupted(executableTask.get(), elapsedSince(startNanos));
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while executing B2 ready task", exception);
        }
    }

    private Optional<WorkerTaskRecord> executableTaskFromDecision(
            WorkerRecordDecision decision,
            long taskId,
            Acknowledgment acknowledgment
    ) {
        if (isExecutableB2RunningTask(decision.task())) {
            return Optional.of(decision.task());
        }

        if (decision.action() == WorkerRecordAction.PROCEED) {
            Optional<WorkerTaskRecord> startedTask = workerTaskRepository.b2StartExecution(taskId);
            if (startedTask.isPresent()) {
                return startedTask;
            }

            WorkerRecordDecision reclassifiedDecision = workerTaskClassifier.reclassifyAfterGuardMiss(
                    taskId,
                    "guarded B2 start affected 0 rows");
            if (isExecutableB2RunningTask(reclassifiedDecision.task())) {
                return Optional.of(reclassifiedDecision.task());
            }
            applyRecordDecision(reclassifiedDecision, taskId, acknowledgment);
            return Optional.empty();
        }

        applyRecordDecision(decision, taskId, acknowledgment);
        return Optional.empty();
    }

    private boolean isExecutableB2RunningTask(WorkerTaskRecord task) {
        return task != null && task.status() == TaskStatus.RUNNING;
    }

    private void applyRecordDecision(WorkerRecordDecision decision, long taskId, Acknowledgment acknowledgment) {
        switch (decision.action()) {
            case ACK -> {
                acknowledge(taskId, acknowledgment, decision.reason());
            }
            case REPLAY_DLQ_AND_ACK -> {
                sideEffectPublisher.publishRequiredDlq(decision.task());
                acknowledge(taskId, acknowledgment, decision.reason());
            }
            case NO_ACK -> logTemporaryNoAck(taskId, decision.reason());
            case PROCEED -> logTemporaryNoAck(taskId, "B2 record remained temporarily executable after guard miss");
        }
    }

    private void applyProcessingDecision(long taskId, WorkerProcessingDecision decision, Acknowledgment acknowledgment) {
        if (decision.acknowledge()) {
            acknowledge(taskId, acknowledgment, decision.reason());
            return;
        }

        logTemporaryNoAck(taskId, decision.reason());
    }

    private void acknowledge(long taskId, Acknowledgment acknowledgment, String reason) {
        LOGGER.info("Acknowledging B2 ready record: taskId={}, reason={}", taskId, reason);
        LOGGER.info("event={}, service=worker, mode={}, experiment_run_id={}, task_id={}, reason={}",
                ObservabilityEvents.TASK_ACK_ATTEMPTED,
                workerMetrics.mode(),
                workerMetrics.experimentRunId(),
                taskId,
                reason);
        acknowledgment.acknowledge();
    }

    private void logTemporaryNoAck(long taskId, String reason) {
        LOGGER.info("Leaving B2 ready record unacknowledged pending authoritative progress: taskId={}, reason={}", taskId, reason);
        LOGGER.info("event={}, service=worker, mode={}, experiment_run_id={}, task_id={}, reason={}",
                ObservabilityEvents.TASK_NO_ACK,
                workerMetrics.mode(),
                workerMetrics.experimentRunId(),
                taskId,
                reason);
    }

    private Duration elapsedSince(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos);
    }
}
