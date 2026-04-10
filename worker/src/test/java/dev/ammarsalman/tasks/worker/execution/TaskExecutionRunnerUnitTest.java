package dev.ammarsalman.tasks.worker.execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.handler.TaskHandler;
import dev.ammarsalman.tasks.worker.handler.TaskHandlerRegistry;
import dev.ammarsalman.tasks.worker.lease.HybridLeaseManager;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TaskExecutionRunnerUnitTest {

    private final Clock clock = Clock.fixed(Instant.parse("2026-04-10T10:00:00Z"), ZoneOffset.UTC);

    @AfterEach
    void clearInterruptStatus() {
        Thread.interrupted();
    }

    @Test
    void executeCancelsSubmittedFutureWhenAwaitIsInterrupted() throws Exception {
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        ExecutorService taskHandlerExecutor = mock(ExecutorService.class);
        HybridLeaseManager hybridLeaseManager = mock(HybridLeaseManager.class);
        @SuppressWarnings("unchecked")
        Future<JsonNode> executionFuture = mock(Future.class);

        TaskHandler handler = payload -> jsonNode("{\"sleptMs\":50}");
        when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(handler));
        when(taskHandlerExecutor.submit(any(java.util.concurrent.Callable.class))).thenReturn(executionFuture);
        when(executionFuture.get(anyLong(), eq(TimeUnit.MILLISECONDS))).thenThrow(new InterruptedException("interrupted while waiting"));

        TaskExecutionRunner runner = new TaskExecutionRunner(
                taskHandlerRegistry,
                taskHandlerExecutor,
                workerProperties(),
                hybridLeaseManager,
                clock
        );

        assertThatExceptionOfType(InterruptedException.class).isThrownBy(() -> runner.execute(task()));

        verify(executionFuture).cancel(true);
    }

    @Test
    void executeCancelsSubmittedFutureWhenHandlerSurfacesInterruptedException() throws Exception {
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        ExecutorService taskHandlerExecutor = mock(ExecutorService.class);
        HybridLeaseManager hybridLeaseManager = mock(HybridLeaseManager.class);

        @SuppressWarnings("unchecked")
        Future<JsonNode> executionFuture = mock(Future.class);

        TaskHandler handler = payload -> jsonNode("{\"sleptMs\":50}");
        when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(handler));
        when(taskHandlerExecutor.submit(any(java.util.concurrent.Callable.class))).thenReturn(executionFuture);
        when(executionFuture.get(anyLong(), eq(TimeUnit.MILLISECONDS)))
                .thenThrow(new ExecutionException(new InterruptedException("handler interrupted")));

        TaskExecutionRunner runner = new TaskExecutionRunner(
                taskHandlerRegistry,
                taskHandlerExecutor,
                workerProperties(),
                hybridLeaseManager,
                clock
        );

        assertThatExceptionOfType(InterruptedException.class).isThrownBy(() -> runner.execute(task()));

        assertThat(Thread.currentThread().isInterrupted()).isTrue();
        verify(executionFuture).cancel(true);
    }

    private WorkerProperties workerProperties() {
        WorkerProperties properties = new WorkerProperties();
        properties.setMode(ExecutionMode.HYBRID_LEASED);
        properties.setLeaseDurationSeconds(30);
        properties.setLeaseRenewSeconds(1);
        properties.setMaxRetriesDefault(5);
        properties.getWorker().setMaxHandlerRuntimeMs(240000);
        return properties;
    }

    private WorkerTaskRecord task() {
        return new WorkerTaskRecord(
                42L,
                TaskStatus.RUNNING,
                "sleep",
                jsonNode("{\"durationMs\":50}"),
                null,
                1,
                5,
                clock.instant().minusSeconds(30),
                null,
                "worker-1",
                clock.instant().plusSeconds(30),
                clock.instant(),
                null,
                null,
                "corr-interrupt",
                clock.instant().minusSeconds(60),
                clock.instant().minusSeconds(30),
                clock.instant(),
                null,
                true,
                true);
    }

    private JsonNode jsonNode(String value) {
        try {
            return TaskJsonSupport.newObjectMapper().readTree(value);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid test JSON", exception);
        }
    }
}
