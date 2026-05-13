package dev.ammarsalman.tasks.scheduler.reaper;

import static dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport.registerDatasourceAndDbEnv;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerTaskDlqPublisher;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerTaskEventPublisher;
import dev.ammarsalman.tasks.scheduler.metrics.SchedulerMetrics;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoveryRepository;
import dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@JdbcTest(properties = {"spring.task.scheduling.enabled=false", "spring.flyway.enabled=false"})
@Import(ReaperRecoveryRepository.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers(disabledWithoutDocker = true)
class OrphanExhaustedRecoveryIntegrationTest {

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
    private ReaperRecoveryRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void recoverOrphanExhaustedTransitionsQueuedTaskToDeadAndClearsPendingMarker() {
        SchedulerTaskEventPublisher eventPublisher = org.mockito.Mockito.mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = org.mockito.Mockito.mock(SchedulerTaskDlqPublisher.class);
        OrphanExhaustedRecoveryService service = new OrphanExhaustedRecoveryService(
                repository,
                eventPublisher,
                dlqPublisher,
                schedulerProperties(),
                schedulerMetrics(),
                Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC));

        long taskId = insertOrphanExhaustedTask("QUEUED", 5, 5);

        assertThat(service.recoverOrphanExhausted()).isEqualTo(1);

        java.util.Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT status, dead_reason, dead_side_effects_pending_at, finished_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(row.get("status")).isEqualTo("DEAD");
        assertThat(row.get("dead_reason")).isEqualTo(DeadReason.MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE.name());
        assertThat(row.get("dead_side_effects_pending_at")).isNull();
        assertThat(row.get("finished_at")).isNotNull();
        verify(eventPublisher, times(1)).publish(any(TaskEventMessage.class));
        verify(dlqPublisher, times(1)).publish(any(TaskDlqMessage.class));
    }

    @Test
    void recoverOrphanExhaustedReplaysPendingDeadSideEffectsForExistingDeadRows() {
        SchedulerTaskEventPublisher eventPublisher = org.mockito.Mockito.mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = org.mockito.Mockito.mock(SchedulerTaskDlqPublisher.class);
        OrphanExhaustedRecoveryService service = new OrphanExhaustedRecoveryService(
                repository,
                eventPublisher,
                dlqPublisher,
                schedulerProperties(),
                schedulerMetrics(),
                Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC));

        long taskId = insertPendingOrphanDeadTask();

        assertThat(service.recoverOrphanExhausted()).isEqualTo(1);

        java.util.Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT status, dead_reason, dead_side_effects_pending_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(row.get("status")).isEqualTo("DEAD");
        assertThat(row.get("dead_reason")).isEqualTo(DeadReason.MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE.name());
        assertThat(row.get("dead_side_effects_pending_at")).isNull();
        verify(eventPublisher, times(1)).publish(any(TaskEventMessage.class));
        verify(dlqPublisher, times(1)).publish(any(TaskDlqMessage.class));
    }

    @Test
    void recoverOrphanExhaustedLeavesPendingMarkerWhenDeadSideEffectPublishFails() {
        SchedulerTaskEventPublisher eventPublisher = org.mockito.Mockito.mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = org.mockito.Mockito.mock(SchedulerTaskDlqPublisher.class);
        OrphanExhaustedRecoveryService service = new OrphanExhaustedRecoveryService(
                repository,
                eventPublisher,
                dlqPublisher,
                schedulerProperties(),
                schedulerMetrics(),
                Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC));

        long taskId = insertOrphanExhaustedTask("QUEUED", 5, 5);
        org.mockito.Mockito.doThrow(new IllegalStateException("event publish failed")).when(eventPublisher).publish(any(TaskEventMessage.class));

        assertThatThrownBy(service::recoverOrphanExhausted)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("event publish failed");

        java.util.Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT status, dead_reason, dead_side_effects_pending_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(row.get("status")).isEqualTo("DEAD");
        assertThat(row.get("dead_reason")).isEqualTo(DeadReason.MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE.name());
        assertThat(row.get("dead_side_effects_pending_at")).isNotNull();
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

    private long insertOrphanExhaustedTask(String status, int attempts, int maxRetries) {
        return jdbcTemplate.queryForObject(
                """
                INSERT INTO tasks (
                    status,
                    task_type,
                    payload,
                    attempts,
                    max_retries,
                    scheduled_time,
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
                    NOW() - INTERVAL '1 second',
                    ?,
                    ?,
                    NOW(),
                    NOW()
                )
                RETURNING id
                """,
                Long.class,
                status,
                "{\"durationMs\":50}",
                attempts,
                maxRetries,
                "corr-orphan-" + status,
                "idem-orphan-" + status);
    }

    private long insertPendingOrphanDeadTask() {
        return jdbcTemplate.queryForObject(
                """
                INSERT INTO tasks (
                    status,
                    task_type,
                    payload,
                    attempts,
                    max_retries,
                    scheduled_time,
                    dead_reason,
                    last_error,
                    dead_side_effects_pending_at,
                    finished_at,
                    correlation_id,
                    idempotency_key,
                    created_at,
                    updated_at
                ) VALUES (
                    'DEAD',
                    'sleep',
                    CAST(? AS jsonb),
                    5,
                    5,
                    NOW() - INTERVAL '10 seconds',
                    'MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE',
                    'retry budget exhausted without active lease',
                    NOW(),
                    NOW(),
                    ?,
                    ?,
                    NOW(),
                    NOW()
                )
                RETURNING id
                """,
                Long.class,
                "{\"durationMs\":50}",
                "corr-orphan-dead-pending",
                "idem-orphan-dead-pending");
    }
}
