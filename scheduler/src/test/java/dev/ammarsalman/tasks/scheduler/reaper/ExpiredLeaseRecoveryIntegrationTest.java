package dev.ammarsalman.tasks.scheduler.reaper;

import static dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport.registerDatasourceAndDbEnv;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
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
class ExpiredLeaseRecoveryIntegrationTest {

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
    void recoverExpiredLeasesTransitionsBelowLimitTaskToRetryingAndClearsLeaseFields() {
        SchedulerReadyTaskPublisher readyPublisher = org.mockito.Mockito.mock(SchedulerReadyTaskPublisher.class);
        SchedulerTaskEventPublisher eventPublisher = org.mockito.Mockito.mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = org.mockito.Mockito.mock(SchedulerTaskDlqPublisher.class);
        ExpiredLeaseRecoveryService service = new ExpiredLeaseRecoveryService(
                repository,
                readyPublisher,
                eventPublisher,
                dlqPublisher,
                retryBackoffCalculator(),
                schedulerProperties(),
                schedulerMetrics(),
                Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC));

        long taskId = insertRunningTask(1, 5, Instant.now().minusSeconds(30), null, null);

        assertThat(service.recoverExpiredLeases()).isEqualTo(1);

        java.util.Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT status, lease_owner, lease_expires_at, heartbeat_at, finished_at, dead_reason, dead_side_effects_pending_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(row.get("status")).isEqualTo("RETRYING");
        assertThat(row.get("lease_owner")).isNull();
        assertThat(row.get("lease_expires_at")).isNull();
        assertThat(row.get("heartbeat_at")).isNull();
        assertThat(row.get("finished_at")).isNull();
        assertThat(row.get("dead_reason")).isNull();
        assertThat(row.get("dead_side_effects_pending_at")).isNull();
        verify(eventPublisher, times(1)).publish(any(TaskEventMessage.class));
        verify(readyPublisher, never()).publish(any());
        verify(dlqPublisher, never()).publish(any());
    }

    @Test
    void recoverExpiredLeasesTransitionsExhaustedTaskToDeadPublishesSideEffectsAndClearsPendingMarker() {
        SchedulerReadyTaskPublisher readyPublisher = org.mockito.Mockito.mock(SchedulerReadyTaskPublisher.class);
        SchedulerTaskEventPublisher eventPublisher = org.mockito.Mockito.mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = org.mockito.Mockito.mock(SchedulerTaskDlqPublisher.class);
        ExpiredLeaseRecoveryService service = new ExpiredLeaseRecoveryService(
                repository,
                readyPublisher,
                eventPublisher,
                dlqPublisher,
                retryBackoffCalculator(),
                schedulerProperties(),
                schedulerMetrics(),
                Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC));

        long taskId = insertRunningTask(5, 5, Instant.now().minusSeconds(30), null, null);

        assertThat(service.recoverExpiredLeases()).isEqualTo(1);

        java.util.Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT status, dead_reason, finished_at, dead_side_effects_pending_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(row.get("status")).isEqualTo("DEAD");
        assertThat(row.get("dead_reason")).isEqualTo(DeadReason.LEASE_EXPIRED_MAX_RETRIES.name());
        assertThat(row.get("finished_at")).isNotNull();
        assertThat(row.get("dead_side_effects_pending_at")).isNull();
        verify(eventPublisher, times(1)).publish(any(TaskEventMessage.class));
        verify(dlqPublisher, times(1)).publish(any(TaskDlqMessage.class));
        verify(readyPublisher, never()).publish(any());
    }

    @Test
    void recoverExpiredLeasesReplaysPendingDeadSideEffectsForExistingDeadRows() {
        SchedulerReadyTaskPublisher readyPublisher = org.mockito.Mockito.mock(SchedulerReadyTaskPublisher.class);
        SchedulerTaskEventPublisher eventPublisher = org.mockito.Mockito.mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = org.mockito.Mockito.mock(SchedulerTaskDlqPublisher.class);
        ExpiredLeaseRecoveryService service = new ExpiredLeaseRecoveryService(
                repository,
                readyPublisher,
                eventPublisher,
                dlqPublisher,
                retryBackoffCalculator(),
                schedulerProperties(),
                schedulerMetrics(),
                Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC));

        long taskId = insertDeadTaskWithPendingSideEffects();

        assertThat(service.recoverExpiredLeases()).isEqualTo(1);

        java.util.Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT status, dead_reason, dead_side_effects_pending_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(row.get("status")).isEqualTo("DEAD");
        assertThat(row.get("dead_reason")).isEqualTo(DeadReason.LEASE_EXPIRED_MAX_RETRIES.name());
        assertThat(row.get("dead_side_effects_pending_at")).isNull();
        verify(eventPublisher, times(1)).publish(any(TaskEventMessage.class));
        verify(dlqPublisher, times(1)).publish(any(TaskDlqMessage.class));
        verify(readyPublisher, never()).publish(any());
    }

    private SchedulerProperties schedulerProperties() {
        SchedulerProperties properties = new SchedulerProperties();
        properties.setMode(ExecutionMode.HYBRID_LEASED);
        properties.setClaimBatchSize(2);
        properties.setDispatchIntervalSeconds(5);
        properties.setDispatchTimeoutSeconds(60);
        properties.setReaperIntervalSeconds(10);
        properties.getRetry().setBackoffBaseMs(1000);
        properties.getRetry().setBackoffMultiplier(2.0);
        properties.getRetry().setBackoffMaxMs(60000);
        properties.getRetry().setBackoffJitterEnabled(false);
        return properties;
    }

    private RetryBackoffCalculator retryBackoffCalculator() {
        return new RetryBackoffCalculator(schedulerProperties().getRetry());
    }

    private SchedulerMetrics schedulerMetrics() {
        return new SchedulerMetrics(new SimpleMeterRegistry());
    }

    private long insertRunningTask(int attempts, int maxRetries, Instant leaseExpiresAt, String deadReason, Timestamp pendingAt) {
        return jdbcTemplate.queryForObject(
                """
                INSERT INTO tasks (
                    status,
                    task_type,
                    payload,
                    attempts,
                    max_retries,
                    scheduled_time,
                    lease_owner,
                    lease_expires_at,
                    heartbeat_at,
                    dead_reason,
                    dead_side_effects_pending_at,
                    correlation_id,
                    idempotency_key,
                    created_at,
                    updated_at
                ) VALUES (
                    'RUNNING',
                    'sleep',
                    CAST(? AS jsonb),
                    ?,
                    ?,
                    NOW() - INTERVAL '1 second',
                    'worker-1',
                    ?,
                    NOW() - INTERVAL '2 seconds',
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
                "{\"durationMs\":50}",
                attempts,
                maxRetries,
                Timestamp.from(leaseExpiresAt),
                deadReason,
                pendingAt,
                "corr-running-" + attempts + "-" + maxRetries,
                "idem-running-" + attempts + "-" + maxRetries);
    }

    private long insertDeadTaskWithPendingSideEffects() {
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
                    'LEASE_EXPIRED_MAX_RETRIES',
                    'lease expired before completion',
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
                "corr-dead-pending",
                "idem-dead-pending");
    }
}
