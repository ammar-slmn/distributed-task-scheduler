package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.worker.finalise.WorkerOutcomeHandler;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.lease.HybridLeaseManager;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.Acknowledgment;

public class HybridLeasedWorkerExecutionStrategy implements WorkerModeExecutionStrategy {

    private static final Logger LOGGER = LoggerFactory.getLogger(HybridLeasedWorkerExecutionStrategy.class);

    private final WorkerTaskClassifier workerTaskClassifier;
    private final HybridLeaseManager hybridLeaseManager;
    private final WorkerRuntimeSideEffectPublisher sideEffectPublisher;
    private final TaskExecutionRunner taskExecutionRunner;
    private final WorkerOutcomeHandler workerOutcomeHandler;

    public HybridLeasedWorkerExecutionStrategy(
            WorkerTaskClassifier workerTaskClassifier,
            HybridLeaseManager hybridLeaseManager,
            WorkerRuntimeSideEffectPublisher sideEffectPublisher,
            TaskExecutionRunner taskExecutionRunner,
            WorkerOutcomeHandler workerOutcomeHandler
    ) {
        this.workerTaskClassifier = workerTaskClassifier;
        this.hybridLeaseManager = hybridLeaseManager;
        this.sideEffectPublisher = sideEffectPublisher;
        this.taskExecutionRunner = taskExecutionRunner;
        this.workerOutcomeHandler = workerOutcomeHandler;
    }

    @Override
    public void process(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        WorkerRecordDecision initialDecision = workerTaskClassifier.loadAndClassify(message.taskId());

        if (applyRecordDecision(initialDecision, message.taskId(), acknowledgment)) {
            return;
        }

        Optional<WorkerTaskRecord> acquiredTask = hybridLeaseManager.acquire(message.taskId());

        if (acquiredTask.isEmpty()) {
            WorkerRecordDecision reclassifiedDecision = workerTaskClassifier.reclassifyAfterGuardMiss(message.taskId(), "guarded acquire affected 0 rows");
            applyRecordDecision(reclassifiedDecision, message.taskId(), acknowledgment);
            return;
        }

        sideEffectPublisher.publishRunningBestEffort(acquiredTask.get());

        try {
            TaskExecutionOutcome executionOutcome = taskExecutionRunner.execute(acquiredTask.get());
            WorkerProcessingDecision processingDecision = workerOutcomeHandler.handle(acquiredTask.get(), executionOutcome);
            applyProcessingDecision(acquiredTask.get().id(), processingDecision, acknowledgment);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while executing ready task", exception);
        }
    }

    private boolean applyRecordDecision(WorkerRecordDecision decision, long taskId, Acknowledgment acknowledgment) {
        return switch (decision.action()) {
            case PROCEED -> false;
            case ACK -> {
                acknowledge(taskId, acknowledgment, decision.reason());
                yield true;
            }
            case REPLAY_DLQ_AND_ACK -> {
                sideEffectPublisher.publishRequiredDlq(decision.task());
                acknowledge(taskId, acknowledgment, decision.reason());
                yield true;
            }
            case NO_ACK -> {
                logTemporaryNoAck(taskId, decision.reason());
                yield true;
            }
        };
    }

    private void applyProcessingDecision(long taskId, WorkerProcessingDecision decision, Acknowledgment acknowledgment) {
        if (decision.acknowledge()) {
            acknowledge(taskId, acknowledgment, decision.reason());
            return;
        }

        logTemporaryNoAck(taskId, decision.reason());
    }

    private void acknowledge(long taskId, Acknowledgment acknowledgment, String reason) {
        LOGGER.info("Acknowledging ready record: taskId={}, reason={}", taskId, reason);
        acknowledgment.acknowledge();
    }

    private void logTemporaryNoAck(long taskId, String reason) {
        LOGGER.info("Leaving ready record unacknowledged pending authoritative progress: taskId={}, reason={}", taskId, reason);
    }
}
