package dev.ammarsalman.tasks.api.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.kafka.ApiTaskEventPublisher;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport;
import dev.ammarsalman.tasks.testsupport.kafka.TaskKafkaIntegrationTestSupport;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers(disabledWithoutDocker = true)
class TaskApiPublishFailureIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = PostgresIntegrationTestSupport.newPostgresContainer()
            .withDatabaseName("tasks")
            .withUsername("tasks")
            .withPassword("tasks");

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        PostgresIntegrationTestSupport.registerDatasourceAndDbEnv(registry, postgres);
        registry.add("spring.flyway.enabled", () -> false);
        registry.add("MODE", () -> "HYBRID_LEASED");
        registry.add("MAX_RETRIES_DEFAULT", () -> "5");
        TaskKafkaIntegrationTestSupport.registerKafkaBrokerAndTopicEnv(registry, () -> "localhost:9092", 1, (short) 1);
    }

    @BeforeAll
    static void migrateSchema() {
        PostgresIntegrationTestSupport.migrateSchema(postgres);
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private TaskRecordRepository taskRecordRepository;

    @MockBean
    private ApiTaskEventPublisher taskEventPublisher;

    @MockBean
    private ApiReadyTaskPublisher readyTaskPublisher;

    @Test
    void eventPublishFailureKeepsPersistedTaskAndSkipsReadyPublish() {
        doThrow(new IllegalStateException("event failed")).when(taskEventPublisher).publish(any());
        String correlationId = "corr-event-failure-" + UUID.randomUUID();

        ResponseEntity<TaskView> response = submitTask(correlationId, "idem-event-failure-" + UUID.randomUUID());

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().scheduledTime()).isNull();
        assertThat(response.getBody().dispatchedAt()).isNull();
        assertThat(countTasksForIdempotencyKey(response.getBody().idempotencyKey())).isEqualTo(1);
        verify(readyTaskPublisher, never()).publish(any());
    }

    @Test
    void readyPublishFailureKeepsPersistedTaskWithoutDispatchTimestamp() {
        doThrow(new IllegalStateException("ready failed")).when(readyTaskPublisher).publish(any());
        String correlationId = "corr-ready-failure-" + UUID.randomUUID();

        ResponseEntity<TaskView> response = submitTask(correlationId, "idem-ready-failure-" + UUID.randomUUID());

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().scheduledTime()).isNull();
        assertThat(response.getBody().dispatchedAt()).isNull();
        assertThat(countTasksForIdempotencyKey(response.getBody().idempotencyKey())).isEqualTo(1);
        verify(taskEventPublisher).publish(any());
    }

    @Test
    void cancelEventPublishFailureKeepsCancelledTaskAuthoritative() {
        String correlationId = "corr-cancel-event-failure-" + UUID.randomUUID();
        long taskId = insertTask(TaskStatus.QUEUED, correlationId, Instant.now().plus(Duration.ofHours(1)));
        doThrow(new IllegalStateException("cancel event failed")).when(taskEventPublisher).publish(any());

        ResponseEntity<TaskView> response = restTemplate.exchange(
                "/tasks/{id}",
                HttpMethod.DELETE,
                HttpEntity.EMPTY,
                TaskView.class,
                taskId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(response.getBody().deadReason()).isNotNull();
        Map<String, Object> persisted = jdbcTemplate.queryForMap(
                "SELECT status, dead_reason, lease_owner, lease_expires_at, heartbeat_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(persisted.get("status")).isEqualTo("DEAD");
        assertThat(persisted.get("dead_reason")).isEqualTo("CANCELLED");
        assertThat(persisted.get("lease_owner")).isNull();
        assertThat(persisted.get("lease_expires_at")).isNull();
        assertThat(persisted.get("heartbeat_at")).isNull();
        verify(readyTaskPublisher, never()).publish(any());
    }

    @Test
    void readyPublishFollowedByAuthoritativeCancelReturnsCreatedCancelledRepresentation() {
        String correlationId = "corr-ready-cancel-race-" + UUID.randomUUID();

        doAnswer(invocation -> {
            ReadyTaskMessage message = invocation.getArgument(0);
            assertThat(taskRecordRepository.cancel(message.taskId())).isPresent();
            return null;
        }).when(readyTaskPublisher).publish(any());

        ResponseEntity<TaskView> response = submitTask(correlationId, "idem-ready-cancel-race-" + UUID.randomUUID());

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(response.getBody().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(response.getBody().dispatchedAt()).isNull();

        Map<String, Object> persisted = jdbcTemplate.queryForMap(
                "SELECT status, dead_reason, dispatched_at FROM tasks WHERE id = ?",
                response.getBody().id());
        assertThat(persisted.get("status")).isEqualTo("DEAD");
        assertThat(persisted.get("dead_reason")).isEqualTo("CANCELLED");
        assertThat(persisted.get("dispatched_at")).isNull();
    }

    @Test
    void readyPublishFollowedByAuthoritativeWorkerProgressReturnsCreatedRunningRepresentation() {
        String correlationId = "corr-ready-worker-race-" + UUID.randomUUID();

        doAnswer(invocation -> {
            ReadyTaskMessage message = invocation.getArgument(0);
            int updated = jdbcTemplate.update(
                    """
                    UPDATE tasks
                    SET status = 'RUNNING',
                        attempts = 1,
                        lease_owner = 'worker-1',
                        lease_expires_at = NOW() + INTERVAL '30 seconds',
                        heartbeat_at = NOW(),
                        started_at = NOW(),
                        dispatched_at = NULL,
                        updated_at = NOW()
                    WHERE id = ?
                    """,
                    message.taskId());
            assertThat(updated).isEqualTo(1);
            return null;
        }).when(readyTaskPublisher).publish(any());

        ResponseEntity<TaskView> response = submitTask(correlationId, "idem-ready-worker-race-" + UUID.randomUUID());

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(TaskStatus.RUNNING);
        assertThat(response.getBody().attempts()).isEqualTo(1);
        assertThat(response.getBody().dispatchedAt()).isNull();
        assertThat(response.getBody().startedAt()).isNotNull();

        Map<String, Object> persisted = jdbcTemplate.queryForMap(
                "SELECT status, attempts, dispatched_at, lease_owner FROM tasks WHERE id = ?",
                response.getBody().id());
        assertThat(persisted.get("status")).isEqualTo("RUNNING");
        assertThat(((Number) persisted.get("attempts")).intValue()).isEqualTo(1);
        assertThat(persisted.get("dispatched_at")).isNull();
        assertThat(persisted.get("lease_owner")).isEqualTo("worker-1");
    }

    private ResponseEntity<TaskView> submitTask(String correlationId, String idempotencyKey) {
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                idempotencyKey);
        HttpHeaders headers = new HttpHeaders();
        headers.add("X-Correlation-Id", correlationId);
        return restTemplate.exchange("/tasks", HttpMethod.POST, new HttpEntity<>(request, headers), TaskView.class);
    }

    private int countTasksForIdempotencyKey(String idempotencyKey) {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM tasks WHERE idempotency_key = ?", Integer.class, idempotencyKey);
        return count == null ? 0 : count;
    }

    private long insertTask(TaskStatus status, String correlationId, Instant scheduledTime) {
        return java.util.Objects.requireNonNull(jdbcTemplate.queryForObject(
                """
                INSERT INTO tasks (
                    status,
                    task_type,
                    payload,
                    attempts,
                    max_retries,
                    requested_scheduled_time,
                    scheduled_time,
                    idempotency_key,
                    correlation_id
                ) VALUES (
                    ?,
                    ?,
                    CAST(? AS jsonb),
                    ?,
                    ?,
                    ?,
                    ?,
                    ?,
                    ?
                )
                RETURNING id
                """,
                Long.class,
                status.name(),
                "sleep",
                "{\"durationMs\":5000}",
                0,
                5,
                null,
                Timestamp.from(scheduledTime),
                "seeded-" + UUID.randomUUID(),
                correlationId));
    }
}
