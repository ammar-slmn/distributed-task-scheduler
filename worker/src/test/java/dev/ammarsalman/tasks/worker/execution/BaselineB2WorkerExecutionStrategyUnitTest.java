package dev.ammarsalman.tasks.worker.execution;

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.finalise.BaselineB2WorkerOutcomeHandler;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

class BaselineB2WorkerExecutionStrategyUnitTest {

    @AfterEach
    void clearInterruptStatus() {
        Thread.interrupted();
    }

    @Test
    void processStartsQueuedTaskBeforeExecutingAndAcknowledgesAfterOutcome() throws Exception {
        WorkerTaskClassifier workerTaskClassifier = mock(WorkerTaskClassifier.class);
        WorkerTaskRepository workerTaskRepository = mock(WorkerTaskRepository.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2TaskExecutionRunner taskExecutionRunner = mock(BaselineB2TaskExecutionRunner.class);
        BaselineB2WorkerOutcomeHandler workerOutcomeHandler = mock(BaselineB2WorkerOutcomeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        WorkerMetrics workerMetrics = new WorkerMetrics(meterRegistry, workerProperties(ExecutionMode.KAFKA_ONLY_B2));

        WorkerTaskRecord queuedTask = task(88L, TaskStatus.QUEUED, 0, false);
        WorkerTaskRecord runningTask = task(88L, TaskStatus.RUNNING, 1, false);
        TaskExecutionOutcome executionOutcome = TaskExecutionOutcome.success(jsonNode("{\"ok\":true}"));

        when(workerTaskClassifier.loadAndClassify(88L)).thenReturn(WorkerRecordDecision.proceed(queuedTask));
        when(workerTaskRepository.b2StartExecution(88L)).thenReturn(Optional.of(runningTask));
        when(taskExecutionRunner.execute(runningTask)).thenReturn(executionOutcome);
        when(workerOutcomeHandler.handle(runningTask, executionOutcome))
                .thenReturn(WorkerProcessingDecision.acknowledge("b2 finalised"));

        newStrategy(workerTaskClassifier, workerTaskRepository, sideEffectPublisher, taskExecutionRunner, workerOutcomeHandler, workerMetrics)
                .process(new ReadyTaskMessage(88L, "sleep", "corr-b2-start", Instant.parse("2026-04-10T10:00:00Z")), acknowledgment);

        verify(workerTaskRepository).b2StartExecution(88L);
        verify(sideEffectPublisher).publishRunningBestEffort(runningTask);
        verify(acknowledgment).acknowledge();
        assertThat(meterRegistry.find("tasks.worker.b2.start.success.total").counter()).isNull();
        assertThat(meterRegistry.find("tasks.worker.ack.attempted.total").counter()).isNull();
        assertThat(meterRegistry.counter(
                MetricNames.WORKER_EXECUTION_ATTEMPTS_TOTAL,
                MetricTags.TASK_TYPE,
                "sleep",
                MetricTags.OUTCOME,
                "success").count()).isEqualTo(1.0);
        assertThat(meterRegistry.find(MetricNames.WORKER_EXECUTION_DURATION_MS)
                .tag(MetricTags.TASK_TYPE, "sleep")
                .tag(MetricTags.OUTCOME, "success")
                .summary()
                .count()).isEqualTo(1);
    }

    @Test
    void processExecutesRedeliveredRunningTaskWithoutStartingAgain() throws Exception {
        WorkerTaskClassifier workerTaskClassifier = mock(WorkerTaskClassifier.class);
        WorkerTaskRepository workerTaskRepository = mock(WorkerTaskRepository.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2TaskExecutionRunner taskExecutionRunner = mock(BaselineB2TaskExecutionRunner.class);
        BaselineB2WorkerOutcomeHandler workerOutcomeHandler = mock(BaselineB2WorkerOutcomeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        WorkerMetrics workerMetrics = new WorkerMetrics(meterRegistry, workerProperties(ExecutionMode.KAFKA_ONLY_B2));

        WorkerTaskRecord runningTask = task(89L, TaskStatus.RUNNING, 1, false);
        TaskExecutionOutcome executionOutcome = TaskExecutionOutcome.retryableFailure("boom");

        when(workerTaskClassifier.loadAndClassify(89L))
                .thenReturn(WorkerRecordDecision.noAck(runningTask, "authoritative row remains RUNNING"));
        when(taskExecutionRunner.execute(runningTask)).thenReturn(executionOutcome);
        when(workerOutcomeHandler.handle(runningTask, executionOutcome))
                .thenReturn(WorkerProcessingDecision.acknowledge("b2 retry persisted"));

        newStrategy(workerTaskClassifier, workerTaskRepository, sideEffectPublisher, taskExecutionRunner, workerOutcomeHandler)
                .process(new ReadyTaskMessage(89L, "sleep", "corr-b2-running", Instant.parse("2026-04-10T10:00:00Z")), acknowledgment);

        verify(workerTaskRepository, never()).b2StartExecution(89L);
        verify(taskExecutionRunner).execute(runningTask);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void processExecutesRedeliveredRunningTaskEvenWhenLeaseFieldsArePresent() throws Exception {
        WorkerTaskClassifier workerTaskClassifier = mock(WorkerTaskClassifier.class);
        WorkerTaskRepository workerTaskRepository = mock(WorkerTaskRepository.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2TaskExecutionRunner taskExecutionRunner = mock(BaselineB2TaskExecutionRunner.class);
        BaselineB2WorkerOutcomeHandler workerOutcomeHandler = mock(BaselineB2WorkerOutcomeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);

        WorkerTaskRecord leasedRunningTask = task(90L, TaskStatus.RUNNING, 1, true);
        TaskExecutionOutcome executionOutcome = TaskExecutionOutcome.success(jsonNode("{\"ok\":true}"));

        when(workerTaskClassifier.loadAndClassify(90L))
                .thenReturn(WorkerRecordDecision.noAck(leasedRunningTask, "authoritative row is RUNNING under an active lease"));
        when(taskExecutionRunner.execute(leasedRunningTask)).thenReturn(executionOutcome);
        when(workerOutcomeHandler.handle(leasedRunningTask, executionOutcome))
                .thenReturn(WorkerProcessingDecision.acknowledge("b2 finalised"));

        newStrategy(workerTaskClassifier, workerTaskRepository, sideEffectPublisher, taskExecutionRunner, workerOutcomeHandler)
                .process(new ReadyTaskMessage(90L, "sleep", "corr-b2-active-lease", Instant.parse("2026-04-10T10:00:00Z")), acknowledgment);

        verify(taskExecutionRunner).execute(leasedRunningTask);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void processExecutesRunningTaskAfterStartGuardMissReclassifiesToB2Running() throws Exception {
        WorkerTaskClassifier workerTaskClassifier = mock(WorkerTaskClassifier.class);
        WorkerTaskRepository workerTaskRepository = mock(WorkerTaskRepository.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2TaskExecutionRunner taskExecutionRunner = mock(BaselineB2TaskExecutionRunner.class);
        BaselineB2WorkerOutcomeHandler workerOutcomeHandler = mock(BaselineB2WorkerOutcomeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);

        WorkerTaskRecord queuedTask = task(91L, TaskStatus.QUEUED, 0, false);
        WorkerTaskRecord runningTask = task(91L, TaskStatus.RUNNING, 1, false);
        TaskExecutionOutcome executionOutcome = TaskExecutionOutcome.success(jsonNode("{\"ok\":true}"));

        when(workerTaskClassifier.loadAndClassify(91L)).thenReturn(WorkerRecordDecision.proceed(queuedTask));
        when(workerTaskRepository.b2StartExecution(91L)).thenReturn(Optional.empty());
        when(workerTaskClassifier.reclassifyAfterGuardMiss(91L, "guarded B2 start affected 0 rows"))
                .thenReturn(WorkerRecordDecision.noAck(runningTask, "authoritative row remains RUNNING"));
        when(taskExecutionRunner.execute(runningTask)).thenReturn(executionOutcome);
        when(workerOutcomeHandler.handle(runningTask, executionOutcome))
                .thenReturn(WorkerProcessingDecision.acknowledge("b2 finalised"));

        newStrategy(workerTaskClassifier, workerTaskRepository, sideEffectPublisher, taskExecutionRunner, workerOutcomeHandler)
                .process(new ReadyTaskMessage(91L, "sleep", "corr-b2-start-race", Instant.parse("2026-04-10T10:00:00Z")), acknowledgment);

        verify(taskExecutionRunner).execute(runningTask);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void processDoesNotAcknowledgeWhenExecutionIsInterrupted() throws Exception {
        WorkerTaskClassifier workerTaskClassifier = mock(WorkerTaskClassifier.class);
        WorkerTaskRepository workerTaskRepository = mock(WorkerTaskRepository.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        BaselineB2TaskExecutionRunner taskExecutionRunner = mock(BaselineB2TaskExecutionRunner.class);
        BaselineB2WorkerOutcomeHandler workerOutcomeHandler = mock(BaselineB2WorkerOutcomeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        WorkerMetrics workerMetrics = new WorkerMetrics(meterRegistry, workerProperties(ExecutionMode.KAFKA_ONLY_B2));

        WorkerTaskRecord runningTask = task(92L, TaskStatus.RUNNING, 1, false);
        when(workerTaskClassifier.loadAndClassify(92L))
                .thenReturn(WorkerRecordDecision.noAck(runningTask, "authoritative row remains RUNNING"));
        when(taskExecutionRunner.execute(runningTask)).thenThrow(new InterruptedException("worker interrupted"));

        assertThatExceptionOfType(IllegalStateException.class)
                .isThrownBy(() -> newStrategy(workerTaskClassifier, workerTaskRepository, sideEffectPublisher, taskExecutionRunner, workerOutcomeHandler, workerMetrics)
                        .process(new ReadyTaskMessage(92L, "sleep", "corr-b2-interrupt", Instant.parse("2026-04-10T10:00:00Z")), acknowledgment))
                .withCauseInstanceOf(InterruptedException.class);

        verify(acknowledgment, never()).acknowledge();
        assertThat(meterRegistry.counter(
                MetricNames.WORKER_EXECUTION_ATTEMPTS_TOTAL,
                MetricTags.TASK_TYPE,
                "sleep",
                MetricTags.OUTCOME,
                "interrupted").count()).isEqualTo(1.0);
        assertThat(meterRegistry.find(MetricNames.WORKER_EXECUTION_DURATION_MS)
                .tag(MetricTags.TASK_TYPE, "sleep")
                .tag(MetricTags.OUTCOME, "interrupted")
                .summary()
                .count()).isEqualTo(1);
    }

    private BaselineB2WorkerExecutionStrategy newStrategy(
            WorkerTaskClassifier workerTaskClassifier,
            WorkerTaskRepository workerTaskRepository,
            WorkerRuntimeSideEffectPublisher sideEffectPublisher,
            BaselineB2TaskExecutionRunner taskExecutionRunner,
            BaselineB2WorkerOutcomeHandler workerOutcomeHandler
    ) {
        return new BaselineB2WorkerExecutionStrategy(
                workerTaskClassifier,
                workerTaskRepository,
                sideEffectPublisher,
                taskExecutionRunner,
                workerOutcomeHandler,
                new WorkerMetrics(new SimpleMeterRegistry(), workerProperties(ExecutionMode.KAFKA_ONLY_B2)));
    }

    private BaselineB2WorkerExecutionStrategy newStrategy(
            WorkerTaskClassifier workerTaskClassifier,
            WorkerTaskRepository workerTaskRepository,
            WorkerRuntimeSideEffectPublisher sideEffectPublisher,
            BaselineB2TaskExecutionRunner taskExecutionRunner,
            BaselineB2WorkerOutcomeHandler workerOutcomeHandler,
            WorkerMetrics workerMetrics
    ) {
        return new BaselineB2WorkerExecutionStrategy(
                workerTaskClassifier,
                workerTaskRepository,
                sideEffectPublisher,
                taskExecutionRunner,
                workerOutcomeHandler,
                workerMetrics);
    }

    private WorkerProperties workerProperties(ExecutionMode mode) {
        WorkerProperties properties = new WorkerProperties();
        properties.setMode(mode);
        return properties;
    }

    private WorkerTaskRecord task(long id, TaskStatus status, int attempts, boolean activeLease) {
        return new WorkerTaskRecord(
                id,
                status,
                "sleep",
                jsonNode("{\"durationMs\":50}"),
                null,
                attempts,
                5,
                Instant.parse("2026-04-10T09:59:00Z"),
                null,
                activeLease ? "worker-1" : null,
                activeLease ? Instant.parse("2026-04-10T10:01:00Z") : null,
                activeLease ? Instant.parse("2026-04-10T10:00:00Z") : null,
                null,
                null,
                "corr-b2",
                Instant.parse("2026-04-10T09:58:00Z"),
                Instant.parse("2026-04-10T09:59:00Z"),
                status == TaskStatus.RUNNING ? Instant.parse("2026-04-10T10:00:00Z") : null,
                null,
                true,
                activeLease);
    }

    private JsonNode jsonNode(String value) {
        try {
            return TaskJsonSupport.newObjectMapper().readTree(value);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid test JSON", exception);
        }
    }
}
