package dev.ammarsalman.tasks.scheduler.reaper;

import static dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport.registerDatasourceAndDbEnv;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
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
class StaleDispatchRecoveryIntegrationTest {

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
    void recoverStaleDispatchesRefreshesMarkerAndRepublishesCandidate() {
        SchedulerReadyTaskPublisher readyPublisher = org.mockito.Mockito.mock(SchedulerReadyTaskPublisher.class);
        Clock clock = Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC);
        StaleDispatchRecoveryService service = new StaleDispatchRecoveryService(repository, readyPublisher, schedulerProperties(), schedulerMetrics(), clock);

        long taskId = insertStaleDispatchTask("QUEUED", 1, 5, Instant.parse("2026-04-09T11:58:00Z"));

        assertThat(service.recoverStaleDispatches()).isEqualTo(1);

        Timestamp dispatchedAt = jdbcTemplate.queryForObject("SELECT dispatched_at FROM tasks WHERE id = ?", Timestamp.class, taskId);
        assertThat(dispatchedAt).isNotNull();
        assertThat(dispatchedAt.toInstant()).isAfter(Instant.parse("2026-04-09T11:58:00Z"));
        verify(readyPublisher, times(1)).publish(any(ReadyTaskMessage.class));
    }

    @Test
    void recoverStaleDispatchesSkipsExhaustedRows() {
        SchedulerReadyTaskPublisher readyPublisher = org.mockito.Mockito.mock(SchedulerReadyTaskPublisher.class);
        Clock clock = Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC);
        StaleDispatchRecoveryService service = new StaleDispatchRecoveryService(repository, readyPublisher, schedulerProperties(), schedulerMetrics(), clock);

        long taskId = insertStaleDispatchTask("RETRYING", 5, 5, Instant.parse("2026-04-09T11:58:00Z"));

        assertThat(service.recoverStaleDispatches()).isZero();
        verify(readyPublisher, never()).publish(any());
        Timestamp dispatchedAt = jdbcTemplate.queryForObject("SELECT dispatched_at FROM tasks WHERE id = ?", Timestamp.class, taskId);
        assertThat(dispatchedAt.toInstant()).isEqualTo(Instant.parse("2026-04-09T11:58:00Z"));
    }

    @Test
    void recoverStaleDispatchesLeavesRefreshedMarkerWhenRepublishFails() {
        SchedulerReadyTaskPublisher readyPublisher = org.mockito.Mockito.mock(SchedulerReadyTaskPublisher.class);
        Clock clock = Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC);
        StaleDispatchRecoveryService service = new StaleDispatchRecoveryService(repository, readyPublisher, schedulerProperties(), schedulerMetrics(), clock);

        long taskId = insertStaleDispatchTask("QUEUED", 1, 5, Instant.parse("2026-04-09T11:58:00Z"));
        org.mockito.Mockito.doThrow(new IllegalStateException("republish failed")).when(readyPublisher).publish(any(ReadyTaskMessage.class));

        assertThatThrownBy(service::recoverStaleDispatches)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("republish failed");

        Timestamp dispatchedAt = jdbcTemplate.queryForObject("SELECT dispatched_at FROM tasks WHERE id = ?", Timestamp.class, taskId);
        assertThat(dispatchedAt).isNotNull();
        assertThat(dispatchedAt.toInstant()).isAfter(Instant.parse("2026-04-09T11:58:00Z"));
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

    private long insertStaleDispatchTask(String status, int attempts, int maxRetries, Instant dispatchedAt) {
        return jdbcTemplate.queryForObject(
                """
                INSERT INTO tasks (
                    status,
                    task_type,
                    payload,
                    attempts,
                    max_retries,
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
                    NOW() - INTERVAL '1 second',
                    ?,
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
                Timestamp.from(dispatchedAt),
                "corr-stale-" + status + "-" + attempts,
                "idem-stale-" + status + "-" + attempts);
    }
}
