package dev.ammarsalman.tasks.worker.execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.finalise.WorkerOutcomeHandler;
import dev.ammarsalman.tasks.worker.handler.InvalidTaskContractException;
import dev.ammarsalman.tasks.worker.handler.TaskHandler;
import dev.ammarsalman.tasks.worker.handler.TaskHandlerRegistry;
import dev.ammarsalman.tasks.worker.kafka.WorkerRuntimeSideEffectPublisher;
import dev.ammarsalman.tasks.worker.kafka.WorkerTaskDlqPublisher;
import dev.ammarsalman.tasks.worker.kafka.WorkerTaskEventPublisher;
import dev.ammarsalman.tasks.worker.lease.HybridLeaseManager;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.support.Acknowledgment;

class WorkerExecutionServiceUnitTest {

    private final Clock clock = Clock.fixed(Instant.parse("2026-04-05T09:15:30Z"), ZoneOffset.UTC);

    @Test
    void processExecutesSleepTaskAndFinalizesSuccessBeforeAcknowledging() throws Exception {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord queuedTask = task(42L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-success");
            WorkerTaskRecord runningTask = task(42L, TaskStatus.RUNNING, 1, "worker-1", Instant.parse("2026-04-05T09:16:00Z"), Instant.parse("2026-04-05T09:15:35Z"), Instant.parse("2026-04-05T09:15:30Z"), null, "corr-success");
            WorkerTaskRecord succeededTask = new WorkerTaskRecord(
                    42L,
                    TaskStatus.SUCCEEDED,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    jsonNode("{\"sleptMs\":50}"),
                    1,
                    5,
                    runningTask.scheduledTime(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    "corr-success",
                    runningTask.createdAt(),
                    Instant.parse("2026-04-05T09:15:31Z"),
                    runningTask.startedAt(),
                    Instant.parse("2026-04-05T09:15:31Z"),
                    true,
                    false);

            TaskHandler handler = payload -> jsonNode("{\"sleptMs\":50}");

            when(repository.findById(42L)).thenReturn(Optional.of(queuedTask));
            when(repository.acquireForExecution(42L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(handler));
            when(repository.finalizeSuccess(42L, "worker-1", jsonNode("{\"sleptMs\":50}"))).thenReturn(Optional.of(succeededTask));

            service.process(new ReadyTaskMessage(42L, "sleep", "corr-success", clock.instant()), acknowledgment);

            verify(repository).finalizeSuccess(42L, "worker-1", jsonNode("{\"sleptMs\":50}"));
            verify(acknowledgment).acknowledge();

            ArgumentCaptor<TaskEventMessage> eventCaptor = ArgumentCaptor.forClass(TaskEventMessage.class);
            verify(eventPublisher, times(2)).publish(eventCaptor.capture());
            assertThat(eventCaptor.getAllValues())
                    .extracting(TaskEventMessage::eventType)
                    .containsExactly(EventType.TASK_RUNNING, EventType.TASK_SUCCEEDED);
            verify(dlqPublisher, never()).publish(any());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processAcknowledgesWhenSuccessFinaliseRaceResolvesToSucceeded() throws Exception {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord queuedTask = task(43L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-success-race-succeeded");
            WorkerTaskRecord runningTask = task(43L, TaskStatus.RUNNING, 1, "worker-1", Instant.parse("2026-04-05T09:16:00Z"), Instant.parse("2026-04-05T09:15:35Z"), Instant.parse("2026-04-05T09:15:30Z"), null, "corr-success-race-succeeded");
            WorkerTaskRecord succeededTask = new WorkerTaskRecord(
                    43L,
                    TaskStatus.SUCCEEDED,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    jsonNode("{\"sleptMs\":50}"),
                    1,
                    5,
                    runningTask.scheduledTime(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    "corr-success-race-succeeded",
                    runningTask.createdAt(),
                    Instant.parse("2026-04-05T09:15:31Z"),
                    runningTask.startedAt(),
                    Instant.parse("2026-04-05T09:15:31Z"),
                    true,
                    false);

            TaskHandler handler = payload -> jsonNode("{\"sleptMs\":50}");

            when(repository.findById(43L)).thenReturn(Optional.of(queuedTask), Optional.of(succeededTask));
            when(repository.acquireForExecution(43L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(handler));
            when(repository.finalizeSuccess(43L, "worker-1", jsonNode("{\"sleptMs\":50}"))).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(43L, "sleep", "corr-success-race-succeeded", clock.instant()), acknowledgment);

            verify(acknowledgment).acknowledge();
            verify(dlqPublisher, never()).publish(any());

            ArgumentCaptor<TaskEventMessage> eventCaptor = ArgumentCaptor.forClass(TaskEventMessage.class);
            verify(eventPublisher, times(1)).publish(eventCaptor.capture());
            assertThat(eventCaptor.getValue().eventType()).isEqualTo(EventType.TASK_RUNNING);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processAcknowledgesWhenSuccessFinaliseRaceResolvesToCancelledDead() throws Exception {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord queuedTask = task(44L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-success-race-cancelled");
            WorkerTaskRecord runningTask = task(44L, TaskStatus.RUNNING, 1, "worker-1", Instant.parse("2026-04-05T09:16:00Z"), Instant.parse("2026-04-05T09:15:35Z"), Instant.parse("2026-04-05T09:15:30Z"), null, "corr-success-race-cancelled");
            WorkerTaskRecord cancelledDeadTask = new WorkerTaskRecord(
                    44L,
                    TaskStatus.DEAD,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    1,
                    5,
                    runningTask.scheduledTime(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    DeadReason.CANCELLED,
                    "corr-success-race-cancelled",
                    runningTask.createdAt(),
                    Instant.parse("2026-04-05T09:15:31Z"),
                    runningTask.startedAt(),
                    Instant.parse("2026-04-05T09:15:31Z"),
                    true,
                    false);

            TaskHandler handler = payload -> jsonNode("{\"sleptMs\":50}");

            when(repository.findById(44L)).thenReturn(Optional.of(queuedTask), Optional.of(cancelledDeadTask));
            when(repository.acquireForExecution(44L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(handler));
            when(repository.finalizeSuccess(44L, "worker-1", jsonNode("{\"sleptMs\":50}"))).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(44L, "sleep", "corr-success-race-cancelled", clock.instant()), acknowledgment);

            verify(acknowledgment).acknowledge();
            verify(dlqPublisher, never()).publish(any());
            verify(eventPublisher, times(1)).publish(any(TaskEventMessage.class));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processDoesNotAcknowledgeWhenSuccessFinaliseRaceResolvesToTemporaryRunningState() throws Exception {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord queuedTask = task(45L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-success-race-running");
            WorkerTaskRecord runningTask = task(45L, TaskStatus.RUNNING, 1, "worker-1", Instant.parse("2026-04-05T09:16:00Z"), Instant.parse("2026-04-05T09:15:35Z"), Instant.parse("2026-04-05T09:15:30Z"), null, "corr-success-race-running");
            WorkerTaskRecord reloadedRunningTask = task(45L, TaskStatus.RUNNING, 1, "worker-other", Instant.parse("2026-04-05T09:16:10Z"), Instant.parse("2026-04-05T09:15:40Z"), Instant.parse("2026-04-05T09:15:30Z"), null, "corr-success-race-running");

            TaskHandler handler = payload -> jsonNode("{\"sleptMs\":50}");

            when(repository.findById(45L)).thenReturn(Optional.of(queuedTask), Optional.of(reloadedRunningTask));
            when(repository.acquireForExecution(45L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(handler));
            when(repository.finalizeSuccess(45L, "worker-1", jsonNode("{\"sleptMs\":50}"))).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(45L, "sleep", "corr-success-race-running", clock.instant()), acknowledgment);

            verify(acknowledgment, never()).acknowledge();
            verify(dlqPublisher, never()).publish(any());
            verify(eventPublisher, times(1)).publish(any(TaskEventMessage.class));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processAcknowledgesConclusiveNonRunnableTerminalTaskWithoutExecuting() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            when(repository.findById(9L)).thenReturn(Optional.of(task(9L, TaskStatus.SUCCEEDED, 1, null, null, null, null, null, "corr-terminal")));

            service.process(new ReadyTaskMessage(9L, "sleep", "corr-terminal", clock.instant()), acknowledgment);

            verify(acknowledgment).acknowledge();
            verify(repository, never()).acquireForExecution(any(Long.class), any(), any(Integer.class));
            verify(eventPublisher, never()).publish(any());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processDoesNotAcknowledgeWhenAuthoritativeRowIsMissing() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            when(repository.findById(11L)).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(11L, "sleep", "corr-missing", clock.instant()), acknowledgment);

            verify(acknowledgment, never()).acknowledge();
            verify(repository, never()).acquireForExecution(any(Long.class), any(), any(Integer.class));
            verify(eventPublisher, never()).publish(any());
            verify(dlqPublisher, never()).publish(any());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processDoesNotAcknowledgeWhenAuthoritativeRowIsRunningUnderActiveLease() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord runningTask = task(
                    12L,
                    TaskStatus.RUNNING,
                    1,
                    "worker-other",
                    clock.instant().plusSeconds(30),
                    clock.instant(),
                    clock.instant().minusSeconds(5),
                    null,
                    "corr-running-active");

            when(repository.findById(12L)).thenReturn(Optional.of(runningTask));

            service.process(new ReadyTaskMessage(12L, "sleep", "corr-running-active", clock.instant()), acknowledgment);

            verify(acknowledgment, never()).acknowledge();
            verify(repository, never()).acquireForExecution(any(Long.class), any(), any(Integer.class));
            verify(eventPublisher, never()).publish(any());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processDoesNotAcknowledgeWhenAuthoritativeRowIsRunningWithoutActiveLease() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord expiredRunningTask = task(
                    16L,
                    TaskStatus.RUNNING,
                    1,
                    "worker-other",
                    clock.instant().minusSeconds(5),
                    clock.instant().minusSeconds(10),
                    clock.instant().minusSeconds(30),
                    null,
                    "corr-running-expired");

            when(repository.findById(16L)).thenReturn(Optional.of(expiredRunningTask));

            service.process(new ReadyTaskMessage(16L, "sleep", "corr-running-expired", clock.instant()), acknowledgment);

            verify(acknowledgment, never()).acknowledge();
            verify(repository, never()).acquireForExecution(any(Long.class), any(), any(Integer.class));
            verify(eventPublisher, never()).publish(any());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processAcknowledgesDbAuthoredFutureScheduledTaskWithoutAttemptingAcquire() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord futureTask = new WorkerTaskRecord(
                    13L,
                    TaskStatus.QUEUED,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    0,
                    5,
                    clock.instant().plusSeconds(60),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    "corr-future",
                    clock.instant().minusSeconds(60),
                    clock.instant().minusSeconds(5),
                    null,
                    null,
                    false,
                    false);

            when(repository.findById(13L)).thenReturn(Optional.of(futureTask));

            service.process(new ReadyTaskMessage(13L, "sleep", "corr-future", clock.instant()), acknowledgment);

            verify(acknowledgment).acknowledge();
            verify(repository, never()).acquireForExecution(any(Long.class), any(), any(Integer.class));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processAttemptsAcquireWhenDbAuthoredRowIsDueEvenIfScheduledTimeLooksFutureToWorkerClock() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord dueByDbTask = new WorkerTaskRecord(
                    17L,
                    TaskStatus.QUEUED,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    0,
                    5,
                    clock.instant().plusSeconds(60),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    "corr-db-due",
                    clock.instant().minusSeconds(60),
                    clock.instant().minusSeconds(5),
                    null,
                    null,
                    true,
                    false);

            when(repository.findById(17L)).thenReturn(Optional.of(dueByDbTask), Optional.of(dueByDbTask));
            when(repository.acquireForExecution(17L, "worker-1", 30)).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(17L, "sleep", "corr-db-due", clock.instant()), acknowledgment);

            verify(acknowledgment, never()).acknowledge();
            verify(repository).acquireForExecution(17L, "worker-1", 30);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processAcknowledgesExhaustedTaskWithoutAttemptingAcquire() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord exhaustedTask = new WorkerTaskRecord(
                    15L,
                    TaskStatus.RETRYING,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    5,
                    5,
                    clock.instant().minusSeconds(60),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    "corr-exhausted",
                    clock.instant().minusSeconds(60),
                    clock.instant().minusSeconds(5),
                    null,
                    null,
                    true,
                    false);

            when(repository.findById(15L)).thenReturn(Optional.of(exhaustedTask));

            service.process(new ReadyTaskMessage(15L, "sleep", "corr-exhausted", clock.instant()), acknowledgment);

            verify(acknowledgment).acknowledge();
            verify(repository, never()).acquireForExecution(any(Long.class), any(), any(Integer.class));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processDoesNotAcknowledgeWhenAcquireRacesAfterRunnablePreCheck() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord runnableTask = task(14L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-race");

            when(repository.findById(14L)).thenReturn(Optional.of(runnableTask), Optional.of(runnableTask));
            when(repository.acquireForExecution(14L, "worker-1", 30)).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(14L, "sleep", "corr-race", clock.instant()), acknowledgment);

            verify(acknowledgment, never()).acknowledge();
            verify(repository).acquireForExecution(14L, "worker-1", 30);
            verify(eventPublisher, never()).publish(any());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processAcknowledgesWhenAcquireRaceResolvesToCancelledDead() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord runnableTask = task(18L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-acquire-cancelled");
            WorkerTaskRecord cancelledDeadTask = new WorkerTaskRecord(
                    18L,
                    TaskStatus.DEAD,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    0,
                    5,
                    clock.instant().minusSeconds(30),
                    null,
                    null,
                    null,
                    null,
                    null,
                    DeadReason.CANCELLED,
                    "corr-acquire-cancelled",
                    clock.instant().minusSeconds(60),
                    clock.instant().minusSeconds(5),
                    null,
                    clock.instant().minusSeconds(5),
                    true,
                    false);

            when(repository.findById(18L)).thenReturn(Optional.of(runnableTask), Optional.of(cancelledDeadTask));
            when(repository.acquireForExecution(18L, "worker-1", 30)).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(18L, "sleep", "corr-acquire-cancelled", clock.instant()), acknowledgment);

            verify(acknowledgment).acknowledge();
            verify(dlqPublisher, never()).publish(any());
            verify(repository).acquireForExecution(18L, "worker-1", 30);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processReplaysDlqWhenAcquireRaceResolvesToWorkerOwnedDead() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord runnableTask = task(19L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-acquire-dead");
            WorkerTaskRecord deadTask = new WorkerTaskRecord(
                    19L,
                    TaskStatus.DEAD,
                    "sleep",
                    jsonNode("{\"durationMs\":0}"),
                    null,
                    1,
                    5,
                    clock.instant().minusSeconds(30),
                    null,
                    null,
                    null,
                    null,
                    "sleep payload.durationMs must be positive",
                    DeadReason.UNKNOWN,
                    "corr-acquire-dead",
                    clock.instant().minusSeconds(60),
                    clock.instant().minusSeconds(5),
                    clock.instant().minusSeconds(10),
                    clock.instant().minusSeconds(5),
                    true,
                    false);

            when(repository.findById(19L)).thenReturn(Optional.of(runnableTask), Optional.of(deadTask));
            when(repository.acquireForExecution(19L, "worker-1", 30)).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(19L, "sleep", "corr-acquire-dead", clock.instant()), acknowledgment);

            verify(dlqPublisher).publish(any(TaskDlqMessage.class));
            verify(acknowledgment).acknowledge();
            verify(eventPublisher, never()).publish(any());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processReplaysDlqForAlreadyDeadWorkerOwnedTaskAndOnlyAcknowledgesAfterPublishSucceeds() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord deadTask = new WorkerTaskRecord(
                    88L,
                    TaskStatus.DEAD,
                    "sleep",
                    jsonNode("{\"durationMs\":0}"),
                    null,
                    1,
                    5,
                    clock.instant().minusSeconds(30),
                    null,
                    null,
                    null,
                    null,
                    "sleep payload.durationMs must be positive",
                    DeadReason.UNKNOWN,
                    "corr-dead-redelivery",
                    clock.instant().minusSeconds(60),
                    clock.instant().minusSeconds(5),
                    clock.instant().minusSeconds(10),
                    clock.instant().minusSeconds(5),
                    true,
                    false);

            when(repository.findById(88L)).thenReturn(Optional.of(deadTask), Optional.of(deadTask));
            doThrow(new IllegalStateException("dlq unavailable")).doNothing().when(dlqPublisher).publish(any(TaskDlqMessage.class));

            assertThatThrownBy(() -> service.process(new ReadyTaskMessage(88L, "sleep", "corr-dead-redelivery", clock.instant()), acknowledgment))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("dlq unavailable");

            verify(acknowledgment, never()).acknowledge();
            verify(repository, never()).acquireForExecution(any(Long.class), any(), any(Integer.class));

            service.process(new ReadyTaskMessage(88L, "sleep", "corr-dead-redelivery", clock.instant()), acknowledgment);

            verify(dlqPublisher, times(2)).publish(any(TaskDlqMessage.class));
            verify(acknowledgment).acknowledge();
            verify(eventPublisher, never()).publish(any());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processAcknowledgesCancelledDeadTaskWithoutReplayingDlq() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord cancelledDeadTask = new WorkerTaskRecord(
                    90L,
                    TaskStatus.DEAD,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    0,
                    5,
                    clock.instant().minusSeconds(30),
                    null,
                    null,
                    null,
                    null,
                    null,
                    DeadReason.CANCELLED,
                    "corr-cancelled-dead",
                    clock.instant().minusSeconds(60),
                    clock.instant().minusSeconds(5),
                    null,
                    clock.instant().minusSeconds(5),
                    true,
                    false);

            when(repository.findById(90L)).thenReturn(Optional.of(cancelledDeadTask));

            service.process(new ReadyTaskMessage(90L, "sleep", "corr-cancelled-dead", clock.instant()), acknowledgment);

            verify(acknowledgment).acknowledge();
            verify(dlqPublisher, never()).publish(any());
            verify(repository, never()).acquireForExecution(any(Long.class), any(), any(Integer.class));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processStopsWithoutFinaliseWhenLeaseRenewalLosesAuthority() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(1));

            WorkerTaskRecord queuedTask = task(55L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-renew-loss");
            WorkerTaskRecord runningTask = task(55L, TaskStatus.RUNNING, 1, "worker-1", clock.instant().plusSeconds(30), clock.instant(), clock.instant(), null, "corr-renew-loss");

            TaskHandler blockingHandler = payload -> {
                while (true) {
                    Thread.sleep(50L);
                }
            };

            when(repository.findById(55L)).thenReturn(Optional.of(queuedTask));
            when(repository.acquireForExecution(55L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(blockingHandler));
            when(repository.renewLease(55L, "worker-1", 30)).thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(55L, "sleep", "corr-renew-loss", clock.instant()), acknowledgment);

            verify(repository, never()).finalizeSuccess(any(Long.class), any(), any());
            verify(acknowledgment, never()).acknowledge();
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processTransitionsInvalidContractTaskToDeadAndAcknowledgesAfterDlqPublish() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord queuedTask = task(77L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-invalid");
            WorkerTaskRecord runningTask = task(77L, TaskStatus.RUNNING, 1, "worker-1", clock.instant().plusSeconds(30), clock.instant(), clock.instant(), null, "corr-invalid");
            WorkerTaskRecord deadTask = new WorkerTaskRecord(
                    77L,
                    TaskStatus.DEAD,
                    "sleep",
                    jsonNode("{\"durationMs\":0}"),
                    null,
                    1,
                    5,
                    runningTask.scheduledTime(),
                    null,
                    null,
                    null,
                    null,
                    "sleep payload.durationMs must be positive",
                    DeadReason.UNKNOWN,
                    "corr-invalid",
                    runningTask.createdAt(),
                    clock.instant(),
                    runningTask.startedAt(),
                    clock.instant(),
                    true,
                    false);

            TaskHandler invalidHandler = payload -> {
                throw new InvalidTaskContractException("sleep payload.durationMs must be positive");
            };

            when(repository.findById(77L)).thenReturn(Optional.of(queuedTask));
            when(repository.acquireForExecution(77L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(invalidHandler));
            when(repository.transitionToDead(77L, "worker-1", DeadReason.UNKNOWN, "sleep payload.durationMs must be positive"))
                    .thenReturn(Optional.of(deadTask));

            service.process(new ReadyTaskMessage(77L, "sleep", "corr-invalid", clock.instant()), acknowledgment);

            verify(repository).transitionToDead(77L, "worker-1", DeadReason.UNKNOWN, "sleep payload.durationMs must be positive");
            verify(dlqPublisher).publish(any(TaskDlqMessage.class));
            verify(acknowledgment).acknowledge();

            ArgumentCaptor<TaskEventMessage> eventCaptor = ArgumentCaptor.forClass(TaskEventMessage.class);
            verify(eventPublisher, times(3)).publish(eventCaptor.capture());
            assertThat(eventCaptor.getAllValues())
                    .extracting(TaskEventMessage::eventType)
                    .containsExactly(EventType.TASK_RUNNING, EventType.TASK_FAILED, EventType.TASK_DEAD);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processTransitionsRetryableHandlerFailureToRetryingAndAcknowledges() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord queuedTask = task(101L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-retryable");
            WorkerTaskRecord runningTask = task(101L, TaskStatus.RUNNING, 1, "worker-1", clock.instant().plusSeconds(30), clock.instant(), clock.instant(), null, "corr-retryable");
            WorkerTaskRecord retryingTask = new WorkerTaskRecord(
                    101L,
                    TaskStatus.RETRYING,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    1,
                    5,
                    clock.instant().plusSeconds(1),
                    null,
                    null,
                    null,
                    null,
                    "RuntimeException: boom",
                    null,
                    "corr-retryable",
                    runningTask.createdAt(),
                    clock.instant(),
                    runningTask.startedAt(),
                    null,
                    true,
                    false);

            TaskHandler failingHandler = payload -> {
                throw new RuntimeException("boom");
            };

            when(repository.findById(101L)).thenReturn(Optional.of(queuedTask));
            when(repository.acquireForExecution(101L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(failingHandler));
            when(repository.transitionToRetrying(101L, "worker-1", 1000L, "RuntimeException: boom"))
                    .thenReturn(Optional.of(retryingTask));

            service.process(new ReadyTaskMessage(101L, "sleep", "corr-retryable", clock.instant()), acknowledgment);

            verify(repository).transitionToRetrying(101L, "worker-1", 1000L, "RuntimeException: boom");
            verify(acknowledgment).acknowledge();
            verify(dlqPublisher, never()).publish(any());

            ArgumentCaptor<TaskEventMessage> eventCaptor = ArgumentCaptor.forClass(TaskEventMessage.class);
            verify(eventPublisher, times(3)).publish(eventCaptor.capture());
            assertThat(eventCaptor.getAllValues())
                    .extracting(TaskEventMessage::eventType)
                    .containsExactly(EventType.TASK_RUNNING, EventType.TASK_FAILED, EventType.TASK_RETRYING);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processTransitionsExhaustedHandlerFailureToDeadAndAcknowledgesAfterDlqPublish() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord queuedTask = task(102L, TaskStatus.QUEUED, 4, null, null, null, null, null, "corr-exhausted-failure");
            WorkerTaskRecord runningTask = task(102L, TaskStatus.RUNNING, 5, "worker-1", clock.instant().plusSeconds(30), clock.instant(), clock.instant(), null, "corr-exhausted-failure");
            WorkerTaskRecord deadTask = new WorkerTaskRecord(
                    102L,
                    TaskStatus.DEAD,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    5,
                    5,
                    runningTask.scheduledTime(),
                    null,
                    null,
                    null,
                    null,
                    "RuntimeException: boom",
                    DeadReason.MAX_RETRIES_EXCEEDED,
                    "corr-exhausted-failure",
                    runningTask.createdAt(),
                    clock.instant(),
                    runningTask.startedAt(),
                    clock.instant(),
                    true,
                    false);

            TaskHandler failingHandler = payload -> {
                throw new RuntimeException("boom");
            };

            when(repository.findById(102L)).thenReturn(Optional.of(queuedTask));
            when(repository.acquireForExecution(102L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(failingHandler));
            when(repository.transitionToDead(102L, "worker-1", DeadReason.MAX_RETRIES_EXCEEDED, "RuntimeException: boom"))
                    .thenReturn(Optional.of(deadTask));

            service.process(new ReadyTaskMessage(102L, "sleep", "corr-exhausted-failure", clock.instant()), acknowledgment);

            verify(repository).transitionToDead(102L, "worker-1", DeadReason.MAX_RETRIES_EXCEEDED, "RuntimeException: boom");
            verify(dlqPublisher).publish(any(TaskDlqMessage.class));
            verify(acknowledgment).acknowledge();

            ArgumentCaptor<TaskEventMessage> eventCaptor = ArgumentCaptor.forClass(TaskEventMessage.class);
            verify(eventPublisher, times(3)).publish(eventCaptor.capture());
            assertThat(eventCaptor.getAllValues())
                    .extracting(TaskEventMessage::eventType)
                    .containsExactly(EventType.TASK_RUNNING, EventType.TASK_FAILED, EventType.TASK_DEAD);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processDoesNotAcknowledgeWhenRetryTransitionLosesAuthority() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerExecutionService service = newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties(5));

            WorkerTaskRecord queuedTask = task(103L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-retry-lost-authority");
            WorkerTaskRecord runningTask = task(103L, TaskStatus.RUNNING, 1, "worker-1", clock.instant().plusSeconds(30), clock.instant(), clock.instant(), null, "corr-retry-lost-authority");

            TaskHandler failingHandler = payload -> {
                throw new RuntimeException("boom");
            };

            when(repository.findById(103L)).thenReturn(Optional.of(queuedTask));
            when(repository.acquireForExecution(103L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(failingHandler));
            when(repository.transitionToRetrying(103L, "worker-1", 1000L, "RuntimeException: boom"))
                    .thenReturn(Optional.empty());

            service.process(new ReadyTaskMessage(103L, "sleep", "corr-retry-lost-authority", clock.instant()), acknowledgment);

            verify(acknowledgment, never()).acknowledge();
            verify(dlqPublisher, never()).publish(any());

            ArgumentCaptor<TaskEventMessage> eventCaptor = ArgumentCaptor.forClass(TaskEventMessage.class);
            verify(eventPublisher, times(2)).publish(eventCaptor.capture());
            assertThat(eventCaptor.getAllValues())
                    .extracting(TaskEventMessage::eventType)
                    .containsExactly(EventType.TASK_RUNNING, EventType.TASK_FAILED);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void processTransitionsTimeoutBackstopBreachToDeadAndAcknowledgesAfterDlqPublish() {
        WorkerTaskRepository repository = mock(WorkerTaskRepository.class);
        TaskHandlerRegistry taskHandlerRegistry = mock(TaskHandlerRegistry.class);
        WorkerTaskEventPublisher eventPublisher = mock(WorkerTaskEventPublisher.class);
        WorkerTaskDlqPublisher dlqPublisher = mock(WorkerTaskDlqPublisher.class);
        Acknowledgment acknowledgment = mock(Acknowledgment.class);
        ExecutorService executorService = Executors.newSingleThreadExecutor();

        try {
            WorkerProperties workerProperties = workerProperties(1, 5);
            Clock advancingClock = advancingClock(clock.instant(), Duration.ofMillis(10));
            WorkerExecutionService service = newService(
                    repository,
                    taskHandlerRegistry,
                    eventPublisher,
                    dlqPublisher,
                    executorService,
                    workerProperties,
                    advancingClock);

            WorkerTaskRecord queuedTask = task(104L, TaskStatus.QUEUED, 0, null, null, null, null, null, "corr-timeout");
            WorkerTaskRecord runningTask = task(104L, TaskStatus.RUNNING, 1, "worker-1", clock.instant().plusSeconds(30), clock.instant(), clock.instant(), null, "corr-timeout");
            WorkerTaskRecord deadTask = new WorkerTaskRecord(
                    104L,
                    TaskStatus.DEAD,
                    "sleep",
                    jsonNode("{\"durationMs\":50}"),
                    null,
                    1,
                    5,
                    runningTask.scheduledTime(),
                    null,
                    null,
                    null,
                    null,
                    "task execution exceeded tasks.worker.max-handler-runtime-ms",
                    DeadReason.UNKNOWN,
                    "corr-timeout",
                    runningTask.createdAt(),
                    clock.instant(),
                    runningTask.startedAt(),
                    clock.instant(),
                    true,
                    false);

            TaskHandler slowHandler = payload -> {
                Thread.sleep(25L);
                return jsonNode("{\"late\":true}");
            };

            when(repository.findById(104L)).thenReturn(Optional.of(queuedTask));
            when(repository.acquireForExecution(104L, "worker-1", 30)).thenReturn(Optional.of(runningTask));
            when(taskHandlerRegistry.find("sleep")).thenReturn(Optional.of(slowHandler));
            when(repository.transitionToDead(104L, "worker-1", DeadReason.UNKNOWN, "task execution exceeded tasks.worker.max-handler-runtime-ms"))
                    .thenReturn(Optional.of(deadTask));

            service.process(new ReadyTaskMessage(104L, "sleep", "corr-timeout", clock.instant()), acknowledgment);

            verify(repository).transitionToDead(104L, "worker-1", DeadReason.UNKNOWN, "task execution exceeded tasks.worker.max-handler-runtime-ms");
            verify(dlqPublisher).publish(any(TaskDlqMessage.class));
            verify(acknowledgment).acknowledge();
        } finally {
            executorService.shutdownNow();
        }
    }

    private WorkerProperties workerProperties(int leaseRenewSeconds) {
        return workerProperties(leaseRenewSeconds, 240000);
    }

    private WorkerProperties workerProperties(int leaseRenewSeconds, int maxHandlerRuntimeMs) {
        WorkerProperties properties = new WorkerProperties();
        properties.setMode(dev.ammarsalman.tasks.common.ExecutionMode.HYBRID_LEASED);
        properties.setLeaseDurationSeconds(30);
        properties.setLeaseRenewSeconds(leaseRenewSeconds);
        properties.setMaxRetriesDefault(5);
        properties.getKafka().setMaxPollIntervalMs(300000);
        properties.getWorker().setMaxHandlerRuntimeMs(maxHandlerRuntimeMs);
        properties.getRetry().setBackoffBaseMs(1000);
        properties.getRetry().setBackoffMultiplier(2.0);
        properties.getRetry().setBackoffMaxMs(60000);
        properties.getRetry().setBackoffJitterEnabled(false);
        return properties;
    }

    private WorkerExecutionService newService(
            WorkerTaskRepository repository,
            TaskHandlerRegistry taskHandlerRegistry,
            WorkerTaskEventPublisher eventPublisher,
            WorkerTaskDlqPublisher dlqPublisher,
            ExecutorService executorService,
            WorkerProperties workerProperties) {
        return newService(repository, taskHandlerRegistry, eventPublisher, dlqPublisher, executorService, workerProperties, clock);
    }

    private WorkerExecutionService newService(
            WorkerTaskRepository repository,
            TaskHandlerRegistry taskHandlerRegistry,
            WorkerTaskEventPublisher eventPublisher,
            WorkerTaskDlqPublisher dlqPublisher,
            ExecutorService executorService,
            WorkerProperties workerProperties,
            Clock executionClock) {
        WorkerTaskClassifier classifier = new WorkerTaskClassifier(repository);
        HybridLeaseManager leaseManager = new HybridLeaseManager(repository, workerProperties, "worker-1");
        WorkerMetrics workerMetrics = new WorkerMetrics(new SimpleMeterRegistry(), workerProperties);
        WorkerRuntimeSideEffectPublisher sideEffectPublisher = new WorkerRuntimeSideEffectPublisher(eventPublisher, dlqPublisher, workerMetrics, executionClock);
        TaskExecutionRunner taskExecutionRunner = new TaskExecutionRunner(
                taskHandlerRegistry,
                executorService,
                workerProperties,
                leaseManager,
                executionClock);
        WorkerOutcomeHandler outcomeHandler = new WorkerOutcomeHandler(
                repository,
                classifier,
                sideEffectPublisher,
                new RetryBackoffCalculator(workerProperties.getRetry()),
                leaseManager,
                workerMetrics);
        HybridLeasedWorkerExecutionStrategy processor = new HybridLeasedWorkerExecutionStrategy(
                classifier,
                leaseManager,
                sideEffectPublisher,
                taskExecutionRunner,
                outcomeHandler,
                workerMetrics);
        return new WorkerExecutionService(processor);
    }

    private Clock advancingClock(Instant start, Duration increment) {
        return new Clock() {
            private final AtomicInteger calls = new AtomicInteger();

            @Override
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return start.plus(increment.multipliedBy(calls.getAndIncrement()));
            }
        };
    }

    private WorkerTaskRecord task(
            long id,
            TaskStatus status,
            int attempts,
            String leaseOwner,
            Instant leaseExpiresAt,
            Instant heartbeatAt,
            Instant startedAt,
            Instant finishedAt,
            String correlationId) {
        return new WorkerTaskRecord(
                id,
                status,
                "sleep",
                jsonNode("{\"durationMs\":50}"),
                null,
                attempts,
                5,
                clock.instant().minusSeconds(30),
                null,
                leaseOwner,
                leaseExpiresAt,
                heartbeatAt,
                null,
                null,
                correlationId,
                clock.instant().minusSeconds(60),
                clock.instant().minusSeconds(30),
                startedAt,
                finishedAt,
                true,
                leaseOwner != null && leaseExpiresAt != null && leaseExpiresAt.isAfter(clock.instant()));
    }

    private JsonNode jsonNode(String value) {
        try {
            return TaskJsonSupport.newObjectMapper().readTree(value);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid test JSON", exception);
        }
    }
}
