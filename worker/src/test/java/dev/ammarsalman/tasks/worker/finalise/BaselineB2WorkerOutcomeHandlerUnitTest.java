package dev.ammarsalman.tasks.worker.finalise;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.common.config.RetryProperties;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.execution.TaskExecutionOutcome;
import dev.ammarsalman.tasks.worker.execution.WorkerProcessingDecision;
import dev.ammarsalman.tasks.worker.execution.WorkerRecordAction;
import dev.ammarsalman.tasks.worker.execution.WorkerRecordDecision;
import dev.ammarsalman.tasks.worker.execution.WorkerTaskClassifier;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class BaselineB2WorkerOutcomeHandlerUnitTest {

    @Test
    void handleFinalizesSuccessWithB2Guard() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        WorkerTaskClassifier classifier = mock(WorkerTaskClassifier.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2WorkerOutcomeHandler handler = newHandler(repository, classifier, sideEffectPublisher);
        WorkerTaskRecord runningTask = task(101L, TaskStatus.RUNNING, 1, 5, null);
        WorkerTaskRecord succeededTask = task(101L, TaskStatus.SUCCEEDED, 1, 5, null);
        JsonNode result = jsonNode("{\"ok\":true}");

        when(repository.b2FinalizeSuccess(101L, result)).thenReturn(Optional.of(succeededTask));

        WorkerProcessingDecision decision = handler.handle(
                runningTask,
                new TaskExecutionOutcome(TaskExecutionOutcome.Kind.SUCCESS, result, null));

        assertThat(decision.acknowledge()).isTrue();
        verify(repository).b2FinalizeSuccess(101L, result);
        verify(sideEffectPublisher).publishSucceededBestEffort(succeededTask);
    }

    @Test
    void handleRetriesFailureUsingSharedBackoff() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        WorkerTaskClassifier classifier = mock(WorkerTaskClassifier.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2WorkerOutcomeHandler handler = newHandler(repository, classifier, sideEffectPublisher);
        WorkerTaskRecord runningTask = task(102L, TaskStatus.RUNNING, 2, 5, null);
        WorkerTaskRecord retryingTask = task(102L, TaskStatus.RETRYING, 2, 5, null);

        when(repository.b2TransitionToRetrying(102L, 2000L, "RuntimeException: boom"))
                .thenReturn(Optional.of(retryingTask));

        WorkerProcessingDecision decision = handler.handle(
                runningTask,
                new TaskExecutionOutcome(TaskExecutionOutcome.Kind.RETRYABLE_FAILURE, null, "RuntimeException: boom"));

        assertThat(decision.acknowledge()).isTrue();
        verify(sideEffectPublisher).publishFailureBestEffort(runningTask);
        verify(sideEffectPublisher).publishRetryingBestEffort(retryingTask);
    }

    @Test
    void handlePublishesDlqForExhaustedFailure() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        WorkerTaskClassifier classifier = mock(WorkerTaskClassifier.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2WorkerOutcomeHandler handler = newHandler(repository, classifier, sideEffectPublisher);
        WorkerTaskRecord runningTask = task(103L, TaskStatus.RUNNING, 5, 5, null);
        WorkerTaskRecord deadTask = task(103L, TaskStatus.DEAD, 5, 5, DeadReason.MAX_RETRIES_EXCEEDED);

        when(repository.b2TransitionToDead(103L, DeadReason.MAX_RETRIES_EXCEEDED, "RuntimeException: boom"))
                .thenReturn(Optional.of(deadTask));

        WorkerProcessingDecision decision = handler.handle(
                runningTask,
                new TaskExecutionOutcome(TaskExecutionOutcome.Kind.RETRYABLE_FAILURE, null, "RuntimeException: boom"));

        assertThat(decision.acknowledge()).isTrue();
        verify(sideEffectPublisher).publishDeadBestEffort(deadTask);
        verify(sideEffectPublisher).publishRequiredDlq(deadTask);
    }

    @Test
    void handleGuardMissAcknowledgesOnlyAfterConclusiveReclassification() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        WorkerTaskClassifier classifier = mock(WorkerTaskClassifier.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2WorkerOutcomeHandler handler = newHandler(repository, classifier, sideEffectPublisher);
        WorkerTaskRecord runningTask = task(104L, TaskStatus.RUNNING, 1, 5, null);
        WorkerTaskRecord succeededTask = task(104L, TaskStatus.SUCCEEDED, 1, 5, null);
        JsonNode result = jsonNode("{\"ok\":true}");

        when(repository.b2FinalizeSuccess(104L, result)).thenReturn(Optional.empty());
        when(classifier.reclassifyAfterGuardMiss(104L, "guarded B2 success finalise affected 0 rows"))
                .thenReturn(new WorkerRecordDecision(WorkerRecordAction.ACK, succeededTask, "already succeeded"));

        WorkerProcessingDecision decision = handler.handle(
                runningTask,
                new TaskExecutionOutcome(TaskExecutionOutcome.Kind.SUCCESS, result, null));

        assertThat(decision.acknowledge()).isTrue();
        assertThat(decision.reason()).isEqualTo("already succeeded");
    }

    @Test
    void handleRetryGuardMissDoesNotAcknowledgeWhenReclassificationIsTemporary() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        WorkerTaskClassifier classifier = mock(WorkerTaskClassifier.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2WorkerOutcomeHandler handler = newHandler(repository, classifier, sideEffectPublisher);
        WorkerTaskRecord runningTask = task(105L, TaskStatus.RUNNING, 1, 5, null);

        when(repository.b2TransitionToRetrying(105L, 1000L, "RuntimeException: boom"))
                .thenReturn(Optional.empty());
        when(classifier.reclassifyAfterGuardMiss(105L, "guarded B2 retry transition affected 0 rows"))
                .thenReturn(new WorkerRecordDecision(WorkerRecordAction.NO_ACK, runningTask, "authoritative row remains RUNNING"));

        WorkerProcessingDecision decision = handler.handle(
                runningTask,
                new TaskExecutionOutcome(TaskExecutionOutcome.Kind.RETRYABLE_FAILURE, null, "RuntimeException: boom"));

        assertThat(decision.acknowledge()).isFalse();
        assertThat(decision.reason()).isEqualTo("authoritative row remains RUNNING");
    }

    @Test
    void handleDeadGuardMissDoesNotAcknowledgeWhenReclassificationIsTemporary() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        WorkerTaskClassifier classifier = mock(WorkerTaskClassifier.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2WorkerOutcomeHandler handler = newHandler(repository, classifier, sideEffectPublisher);
        WorkerTaskRecord runningTask = task(106L, TaskStatus.RUNNING, 5, 5, null);

        when(repository.b2TransitionToDead(106L, DeadReason.MAX_RETRIES_EXCEEDED, "RuntimeException: boom"))
                .thenReturn(Optional.empty());
        when(classifier.reclassifyAfterGuardMiss(106L, "guarded B2 exhausted dead transition affected 0 rows"))
                .thenReturn(new WorkerRecordDecision(WorkerRecordAction.NO_ACK, runningTask, "authoritative row remains RUNNING"));

        WorkerProcessingDecision decision = handler.handle(
                runningTask,
                new TaskExecutionOutcome(TaskExecutionOutcome.Kind.RETRYABLE_FAILURE, null, "RuntimeException: boom"));

        assertThat(decision.acknowledge()).isFalse();
        assertThat(decision.reason()).isEqualTo("authoritative row remains RUNNING");
    }

    @Test
    void handleGuardMissReplaysDlqBeforeAcknowledgingWhenReclassificationRequiresIt() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        WorkerTaskClassifier classifier = mock(WorkerTaskClassifier.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2WorkerOutcomeHandler handler = newHandler(repository, classifier, sideEffectPublisher);
        WorkerTaskRecord runningTask = task(107L, TaskStatus.RUNNING, 5, 5, null);
        WorkerTaskRecord deadTask = task(107L, TaskStatus.DEAD, 5, 5, DeadReason.MAX_RETRIES_EXCEEDED);

        when(repository.b2TransitionToDead(107L, DeadReason.MAX_RETRIES_EXCEEDED, "RuntimeException: boom"))
                .thenReturn(Optional.empty());
        when(classifier.reclassifyAfterGuardMiss(107L, "guarded B2 exhausted dead transition affected 0 rows"))
                .thenReturn(new WorkerRecordDecision(WorkerRecordAction.REPLAY_DLQ_AND_ACK, deadTask, "already dead and requires DLQ replay before acknowledgment"));

        WorkerProcessingDecision decision = handler.handle(
                runningTask,
                new TaskExecutionOutcome(TaskExecutionOutcome.Kind.RETRYABLE_FAILURE, null, "RuntimeException: boom"));

        assertThat(decision.acknowledge()).isTrue();
        verify(sideEffectPublisher).publishRequiredDlq(deadTask);
    }

    private BaselineB2WorkerOutcomeHandler newHandler(
            WorkerTaskRepository repository,
            WorkerTaskClassifier classifier,
            WorkerRuntimeSideEffectPublisher sideEffectPublisher
    ) {
        RetryProperties retryProperties = new RetryProperties();
        retryProperties.setBackoffBaseMs(1000);
        retryProperties.setBackoffMultiplier(2.0);
        retryProperties.setBackoffMaxMs(60000);
        retryProperties.setBackoffJitterEnabled(false);
        return new BaselineB2WorkerOutcomeHandler(
                repository,
                classifier,
                sideEffectPublisher,
                new RetryBackoffCalculator(retryProperties),
                workerMetrics());
    }

    private WorkerMetrics workerMetrics() {
        WorkerProperties properties = new WorkerProperties();
        properties.setMode(ExecutionMode.KAFKA_ONLY_B2);
        return new WorkerMetrics(new SimpleMeterRegistry(), properties);
    }

    private WorkerTaskRecord task(long id, TaskStatus status, int attempts, int maxRetries, DeadReason deadReason) {
        return new WorkerTaskRecord(
                id,
                status,
                "sleep",
                jsonNode("{\"durationMs\":50}"),
                null,
                attempts,
                maxRetries,
                Instant.parse("2026-04-10T09:59:00Z"),
                null,
                null,
                null,
                null,
                status == TaskStatus.DEAD ? "RuntimeException: boom" : null,
                deadReason,
                "corr-b2",
                Instant.parse("2026-04-10T09:58:00Z"),
                Instant.parse("2026-04-10T09:59:00Z"),
                status == TaskStatus.RUNNING ? Instant.parse("2026-04-10T10:00:00Z") : null,
                status == TaskStatus.SUCCEEDED || status == TaskStatus.DEAD ? Instant.parse("2026-04-10T10:01:00Z") : null,
                true,
                false);
    }

    private JsonNode jsonNode(String value) {
        try {
            return TaskJsonSupport.newObjectMapper().readTree(value);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid test JSON", exception);
        }
    }
}
