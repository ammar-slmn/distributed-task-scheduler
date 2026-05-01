package dev.ammarsalman.tasks.worker.execution;

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.finalise.WorkerOutcomeHandler;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.lease.HybridLeaseManager;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;
import com.fasterxml.jackson.databind.JsonNode;

class HybridLeasedWorkerExecutionStrategyUnitTest {

    @AfterEach
    void clearInterruptStatus() {
        Thread.interrupted();
    }

    @Test
    void processDoesNotAcknowledgeWhenExecutionIsInterrupted() throws Exception {
        WorkerTaskClassifier workerTaskClassifier = mock(WorkerTaskClassifier.class);
        HybridLeaseManager hybridLeaseManager = mock(HybridLeaseManager.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        TaskExecutionRunner taskExecutionRunner = mock(TaskExecutionRunner.class);
        WorkerOutcomeHandler workerOutcomeHandler = mock(WorkerOutcomeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        WorkerMetrics workerMetrics = new WorkerMetrics(meterRegistry, workerProperties());

        WorkerTaskRecord queuedTask = task(88L, TaskStatus.QUEUED);
        WorkerTaskRecord runningTask = task(88L, TaskStatus.RUNNING);

        when(workerTaskClassifier.loadAndClassify(88L)).thenReturn(WorkerRecordDecision.proceed(queuedTask));
        when(hybridLeaseManager.acquire(88L)).thenReturn(Optional.of(runningTask));
        when(taskExecutionRunner.execute(runningTask)).thenThrow(new InterruptedException("worker interrupted"));

        HybridLeasedWorkerExecutionStrategy strategy = new HybridLeasedWorkerExecutionStrategy(
                workerTaskClassifier,
                hybridLeaseManager,
                sideEffectPublisher,
                taskExecutionRunner,
                workerOutcomeHandler,
                workerMetrics);

        assertThatExceptionOfType(IllegalStateException.class)
                .isThrownBy(() -> strategy.process(
                        new ReadyTaskMessage(88L, "sleep", "corr-interrupt", Instant.parse("2026-04-10T10:00:00Z")),
                        acknowledgment)
                ).withCauseInstanceOf(InterruptedException.class);

        verify(sideEffectPublisher).publishRunningBestEffort(runningTask);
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

    @Test
    void processRecordsLeaseMissAndNoAckMetricsWhenAcquireGuardMissRemainsNonRunnable() {
        WorkerTaskClassifier workerTaskClassifier = mock(WorkerTaskClassifier.class);
        HybridLeaseManager hybridLeaseManager = mock(HybridLeaseManager.class);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = mock(WorkerRuntimeSideEffectPublisher.class);
        TaskExecutionRunner taskExecutionRunner = mock(TaskExecutionRunner.class);
        WorkerOutcomeHandler workerOutcomeHandler = mock(WorkerOutcomeHandler.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        WorkerMetrics workerMetrics = new WorkerMetrics(meterRegistry, workerProperties());

        WorkerTaskRecord queuedTask = task(89L, TaskStatus.QUEUED);
        when(workerTaskClassifier.loadAndClassify(89L)).thenReturn(WorkerRecordDecision.proceed(queuedTask));
        when(hybridLeaseManager.acquire(89L)).thenReturn(Optional.empty());
        when(workerTaskClassifier.reclassifyAfterGuardMiss(89L, "guarded acquire affected 0 rows"))
                .thenReturn(WorkerRecordDecision.noAck(queuedTask, "authoritative row remains unavailable"));

        HybridLeasedWorkerExecutionStrategy strategy = new HybridLeasedWorkerExecutionStrategy(
                workerTaskClassifier,
                hybridLeaseManager,
                sideEffectPublisher,
                taskExecutionRunner,
                workerOutcomeHandler,
                workerMetrics);

        strategy.process(
                new ReadyTaskMessage(89L, "sleep", "corr-lease-miss", Instant.parse("2026-04-10T10:00:00Z")),
                acknowledgment);

        verify(acknowledgment, never()).acknowledge();
        assertThat(meterRegistry.counter(MetricNames.WORKER_LEASE_ACQUIRE_MISS_TOTAL).count()).isEqualTo(1.0);
        assertThat(meterRegistry.find("tasks.worker.ready_record.no_ack.total").counter()).isNull();
    }

    private WorkerProperties workerProperties() {
        WorkerProperties properties = new WorkerProperties();
        properties.setMode(ExecutionMode.HYBRID_LEASED);
        return properties;
    }

    private WorkerTaskRecord task(long id, TaskStatus status) {
        return new WorkerTaskRecord(
                id,
                status,
                "sleep",
                jsonNode("{\"durationMs\":50}"),
                null,
                status == TaskStatus.RUNNING ? 1 : 0,
                5,
                Instant.parse("2026-04-10T09:59:00Z"),
                null,
                status == TaskStatus.RUNNING ? "worker-1" : null,
                status == TaskStatus.RUNNING ? Instant.parse("2026-04-10T10:01:00Z") : null,
                status == TaskStatus.RUNNING ? Instant.parse("2026-04-10T10:00:00Z") : null,
                null,
                null,
                "corr-interrupt",
                Instant.parse("2026-04-10T09:58:00Z"),
                Instant.parse("2026-04-10T09:59:00Z"),
                status == TaskStatus.RUNNING ? Instant.parse("2026-04-10T10:00:00Z") : null,
                null,
                true,
                status == TaskStatus.RUNNING
        );
    }

    private JsonNode jsonNode(String value) {
        try {
            return TaskJsonSupport.newObjectMapper().readTree(value);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid test JSON", exception);
        }
    }
}
