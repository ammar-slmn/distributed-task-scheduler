package dev.ammarsalman.tasks.scheduler.dispatch;

import static dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport.registerDatasourceAndDbEnv;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.metrics.SchedulerMetrics;
import dev.ammarsalman.tasks.scheduler.repository.TaskDispatchRepository;
import dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@JdbcTest(properties = {"spring.task.scheduling.enabled=false", "spring.flyway.enabled=false"})
@Import(TaskDispatchRepository.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers(disabledWithoutDocker = true)
class SchedulerDispatchIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = PostgresIntegrationTestSupport.newPostgresContainer()
            .withDatabaseName("tasks")
            .withUsername("tasks")
            .withPassword("tasks");

    @DynamicPropertySource
    static void configureDataSource(DynamicPropertyRegistry registry) {
        registerDatasourceAndDbEnv(registry, postgres);
    }

    @BeforeAll
    static void migrateSchema() {
        PostgresIntegrationTestSupport.migrateSchema(postgres);
    }

    @Autowired
    private TaskDispatchRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private NamedParameterJdbcTemplate namedParameterJdbcTemplate;

    private SchedulerReadyTaskPublisher readyTaskPublisher;
    private SchedulerDispatchService dispatchService;

    @BeforeEach
    void setUpService() {
        readyTaskPublisher = org.mockito.Mockito.mock(SchedulerReadyTaskPublisher.class);
        dispatchService = new SchedulerDispatchService(
                repository,
                readyTaskPublisher,
                schedulerProperties(),
                schedulerMetrics(),
                Clock.fixed(Instant.parse("2026-04-03T10:15:30Z"), ZoneOffset.UTC));
    }

    @Test
    void dispatchDueTasksPublishesSingleBatchOfClaimedRows() {
        long first = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(60), null, "corr-single-1");
        long second = insertTask(TaskStatus.RETRYING, Instant.now().minusSeconds(30), null, "corr-single-2");

        assertThat(dispatchService.dispatchDueTasks()).isEqualTo(2);

        ArgumentCaptor<ReadyTaskMessage> captor = ArgumentCaptor.forClass(ReadyTaskMessage.class);
        verify(readyTaskPublisher, times(2)).publish(captor.capture());
        assertThat(captor.getAllValues())
                .extracting(ReadyTaskMessage::taskId)
                .containsExactly(first, second);
        assertThat(dispatchTimestamp(first)).isNotNull();
        assertThat(dispatchTimestamp(second)).isNotNull();
    }

    @Test
    void dispatchDueTasksDrainsMultipleBatchesUntilBacklogIsEmpty() {
        insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(60), null, "corr-multi-1");
        insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(50), null, "corr-multi-2");
        insertTask(TaskStatus.RETRYING, Instant.now().minusSeconds(40), null, "corr-multi-3");

        assertThat(dispatchService.dispatchDueTasks()).isEqualTo(3);

        verify(readyTaskPublisher, times(3)).publish(any());
        assertThat(dispatchService.dispatchDueTasks()).isZero();
    }

    @Test
    void dispatchDueTasksDoesNotPublishFutureOrAlreadyDispatchedRows() {
        long dueTask = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), null, "corr-due");
        insertTask(TaskStatus.QUEUED, Instant.now().plusSeconds(300), null, "corr-future");
        insertTask(TaskStatus.RETRYING, Instant.now().minusSeconds(20), Instant.now().minusSeconds(5), "corr-dispatched");

        assertThat(dispatchService.dispatchDueTasks()).isEqualTo(1);

        ArgumentCaptor<ReadyTaskMessage> captor = ArgumentCaptor.forClass(ReadyTaskMessage.class);
        verify(readyTaskPublisher).publish(captor.capture());
        assertThat(captor.getValue().taskId()).isEqualTo(dueTask);
    }

    @Test
    void dispatchDueTasksLeavesDurableClaimMarkerOnPublishFailureAndStopsRun() {
        long first = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(60), null, "corr-fail-1");
        long second = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(50), null, "corr-fail-2");
        org.mockito.Mockito.doThrow(new IllegalStateException("publish failed"))
                .when(readyTaskPublisher)
                .publish(any());

        assertThatThrownBy(() -> dispatchService.dispatchDueTasks())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("publish failed");

        verify(readyTaskPublisher, times(1)).publish(any());
        assertThat(dispatchTimestamp(first)).isNotNull();
        assertThat(dispatchTimestamp(second)).isNotNull();
    }

    @Test
    void dispatchDueTasksSkipsTaskCancelledBeforePublishWhenClaimMarkerIsCleared() {
        long taskId = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(60), null, "corr-cancel-race");

        TaskDispatchRepository cancellingRepository = new TaskDispatchRepository(namedParameterJdbcTemplate) {
            private boolean cancelled;

            @Override
            public java.util.Optional<dev.ammarsalman.tasks.scheduler.repository.DispatchableTaskRecord> findById(long id) {
                if (!cancelled && id == taskId) {
                    jdbcTemplate.update(
                            "UPDATE tasks SET status = 'DEAD', dead_reason = 'CANCELLED', dispatched_at = NULL, finished_at = NOW() WHERE id = ?",
                            taskId);
                    cancelled = true;
                }
                return super.findById(id);
            }
        };
        SchedulerReadyTaskPublisher racePublisher = org.mockito.Mockito.mock(SchedulerReadyTaskPublisher.class);
        SchedulerDispatchService raceService = new SchedulerDispatchService(
                cancellingRepository,
                racePublisher,
                schedulerProperties(),
                schedulerMetrics(),
                Clock.fixed(Instant.parse("2026-04-03T10:15:30Z"), ZoneOffset.UTC));

        assertThat(raceService.dispatchDueTasks()).isZero();

        verify(racePublisher, never()).publish(any());
        assertThat(jdbcTemplate.queryForObject("SELECT status FROM tasks WHERE id = ?", String.class, taskId)).isEqualTo("DEAD");
        assertThat(jdbcTemplate.queryForObject("SELECT dead_reason FROM tasks WHERE id = ?", String.class, taskId)).isEqualTo("CANCELLED");
        assertThat(dispatchTimestamp(taskId)).isNull();
    }

    @Test
    void dispatchDueTasksDoesNotRedispatchClaimedRowsAcrossLaterRunsAndAdvancesUpdatedAt() {
        long taskId = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(60), null, "corr-once-only");
        Timestamp originalUpdatedAt = updatedAt(taskId);

        assertThat(dispatchService.dispatchDueTasks()).isEqualTo(1);
        Timestamp claimedUpdatedAt = updatedAt(taskId);

        assertThat(claimedUpdatedAt).isAfter(originalUpdatedAt);
        assertThat(dispatchService.dispatchDueTasks()).isZero();
        verify(readyTaskPublisher, times(1)).publish(any());
        assertThat(updatedAt(taskId)).isEqualTo(claimedUpdatedAt);
    }

    private SchedulerProperties schedulerProperties() {
        SchedulerProperties properties = new SchedulerProperties();
        properties.setMode(ExecutionMode.HYBRID_LEASED);
        properties.setClaimBatchSize(2);
        properties.setDispatchIntervalSeconds(5);
        properties.setDispatchTimeoutSeconds(60);
        properties.setReaperIntervalSeconds(10);
        return properties;
    }

    private SchedulerMetrics schedulerMetrics() {
        return new SchedulerMetrics(new SimpleMeterRegistry());
    }

    private long insertTask(TaskStatus status, Instant scheduledTime, Instant dispatchedAt, String correlationId) {
        return jdbcTemplate.queryForObject(
                """
                INSERT INTO tasks (
                    status,
                    task_type,
                    payload,
                    scheduled_time,
                    dispatched_at,
                    correlation_id,
                    idempotency_key,
                    created_at,
                    updated_at
                ) VALUES (
                    ?,
                    'sleep',
                    CAST(? AS jsonb),
                    ?,
                    ?,
                    ?,
                    ?,
                    NOW(),
                    NOW()
                )
                RETURNING id
                """,
                Long.class,
                status.name(),
                "{\"durationMs\":5000}",
                Timestamp.from(scheduledTime),
                dispatchedAt == null ? null : Timestamp.from(dispatchedAt),
                correlationId,
                correlationId + "-idem");
    }

    private Timestamp dispatchTimestamp(long taskId) {
        return jdbcTemplate.queryForObject("SELECT dispatched_at FROM tasks WHERE id = ?", Timestamp.class, taskId);
    }

    private Timestamp updatedAt(long taskId) {
        return jdbcTemplate.queryForObject("SELECT updated_at FROM tasks WHERE id = ?", Timestamp.class, taskId);
    }
}
