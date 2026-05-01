package dev.ammarsalman.tasks.worker.finalise;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.worker.execution.TaskExecutionOutcome;
import dev.ammarsalman.tasks.worker.execution.WorkerProcessingDecision;
import dev.ammarsalman.tasks.worker.execution.WorkerRecordDecision;
import dev.ammarsalman.tasks.worker.execution.WorkerTaskClassifier;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.lease.HybridLeaseManager;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class WorkerOutcomeHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(WorkerOutcomeHandler.class);

    private final WorkerTaskRepository workerTaskRepository;
    private final WorkerTaskClassifier workerTaskClassifier;
    private final WorkerRuntimeSideEffectPublisher sideEffectPublisher;
    private final RetryBackoffCalculator retryBackoffCalculator;
    private final HybridLeaseManager hybridLeaseManager;
    private final WorkerMetrics workerMetrics;

    public WorkerOutcomeHandler(
            WorkerTaskRepository workerTaskRepository,
            WorkerTaskClassifier workerTaskClassifier,
            WorkerRuntimeSideEffectPublisher sideEffectPublisher,
            RetryBackoffCalculator retryBackoffCalculator,
            HybridLeaseManager hybridLeaseManager,
            WorkerMetrics workerMetrics
    ) {
        this.workerTaskRepository = workerTaskRepository;
        this.workerTaskClassifier = workerTaskClassifier;
        this.sideEffectPublisher = sideEffectPublisher;
        this.retryBackoffCalculator = retryBackoffCalculator;
        this.hybridLeaseManager = hybridLeaseManager;
        this.workerMetrics = workerMetrics;
    }

    public WorkerProcessingDecision handle(WorkerTaskRecord runningTask, TaskExecutionOutcome executionOutcome) {
        return switch (executionOutcome.kind()) {
            case SUCCESS -> finalizeSuccess(runningTask, executionOutcome.result());
            case INVALID_CONTRACT -> transitionInvalidContractToDead(runningTask, executionOutcome.lastError());
            case RETRYABLE_FAILURE -> handleRetryableFailure(runningTask, executionOutcome.lastError());
            case LEASE_LOST -> WorkerProcessingDecision.noAck("worker lost lease authority during execution");
        };
    }

    private WorkerProcessingDecision finalizeSuccess(WorkerTaskRecord runningTask, JsonNode result) {
        Optional<WorkerTaskRecord> succeededTask = workerTaskRepository.finalizeSuccess(runningTask.id(), hybridLeaseManager.workerIdentity(), result);
        if (succeededTask.isEmpty()) {
            workerMetrics.recordGuardedFinaliseMiss();
            return decisionFromReclassification(workerTaskClassifier.reclassifyAfterGuardMiss(
                    runningTask.id(),
                    "guarded success finalise affected 0 rows"));
        }

        workerMetrics.recordTaskCompleted(succeededTask.get(), "succeeded");
        sideEffectPublisher.publishSucceededBestEffort(succeededTask.get());
        return WorkerProcessingDecision.acknowledge("authoritative success finalise persisted");
    }

    private WorkerProcessingDecision transitionInvalidContractToDead(WorkerTaskRecord runningTask, String lastError) {
        sideEffectPublisher.publishFailureBestEffort(runningTask);

        Optional<WorkerTaskRecord> deadTask = workerTaskRepository.transitionToDead(
                runningTask.id(),
                hybridLeaseManager.workerIdentity(),
                DeadReason.UNKNOWN,
                lastError);
        if (deadTask.isEmpty()) {
            workerMetrics.recordGuardedFinaliseMiss();
            LOGGER.warn("Worker lost authority before invalid-contract dead transition for taskId={}", runningTask.id());
            return WorkerProcessingDecision.noAck("lost authority before invalid-contract dead transition");
        }

        workerMetrics.recordTaskDead(deadTask.get());
        workerMetrics.recordTaskCompleted(deadTask.get(), "dead");
        sideEffectPublisher.publishDeadBestEffort(deadTask.get());
        sideEffectPublisher.publishRequiredDlq(deadTask.get());
        return WorkerProcessingDecision.acknowledge("authoritative invalid-contract dead transition persisted");
    }

    private WorkerProcessingDecision handleRetryableFailure(WorkerTaskRecord runningTask, String lastError) {
        sideEffectPublisher.publishFailureBestEffort(runningTask);

        if (runningTask.attempts() < runningTask.maxRetries()) {
            long backoffMs = retryBackoffCalculator.calculateDelay(runningTask.attempts()).toMillis();
            Optional<WorkerTaskRecord> retryingTask = workerTaskRepository.transitionToRetrying(
                    runningTask.id(),
                    hybridLeaseManager.workerIdentity(),
                    backoffMs,
                    lastError
            );
            if (retryingTask.isEmpty()) {
                workerMetrics.recordGuardedFinaliseMiss();
                LOGGER.warn("Worker lost authority before retry transition for taskId={}", runningTask.id());
                return WorkerProcessingDecision.noAck("lost authority before retry transition");
            }

            workerMetrics.recordRetryScheduled(retryingTask.get(), "retryable_failure");
            sideEffectPublisher.publishRetryingBestEffort(retryingTask.get());
            return WorkerProcessingDecision.acknowledge("authoritative retry transition persisted");
        }

        Optional<WorkerTaskRecord> deadTask = workerTaskRepository.transitionToDead(
                runningTask.id(),
                hybridLeaseManager.workerIdentity(),
                DeadReason.MAX_RETRIES_EXCEEDED,
                lastError
        );
        if (deadTask.isEmpty()) {
            workerMetrics.recordGuardedFinaliseMiss();
            LOGGER.warn("Worker lost authority before exhausted dead transition for taskId={}", runningTask.id());
            return WorkerProcessingDecision.noAck("lost authority before exhausted dead transition");
        }

        workerMetrics.recordTaskDead(deadTask.get());
        workerMetrics.recordTaskCompleted(deadTask.get(), "dead");
        sideEffectPublisher.publishDeadBestEffort(deadTask.get());
        sideEffectPublisher.publishRequiredDlq(deadTask.get());
        return WorkerProcessingDecision.acknowledge("authoritative exhausted dead transition persisted");
    }

    private WorkerProcessingDecision decisionFromReclassification(WorkerRecordDecision decision) {
        return switch (decision.action()) {
            case ACK -> WorkerProcessingDecision.acknowledge(decision.reason());
            case REPLAY_DLQ_AND_ACK -> {
                sideEffectPublisher.publishRequiredDlq(decision.task());
                yield WorkerProcessingDecision.acknowledge(decision.reason());
            }
            case PROCEED, NO_ACK -> WorkerProcessingDecision.noAck(decision.reason());
        };
    }
}
