package dev.ammarsalman.tasks.worker.repository;

import static dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport.registerDatasourceAndDbEnv;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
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
@Testcontainers(disabledWithoutDocker = true)
@Import(WorkerTaskRepository.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class WorkerTaskRepositoryIntegrationTest {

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
    private WorkerTaskRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void findByIdReturnsWorkerTaskRow() {
        long taskId = insertReadyTask(TaskStatus.QUEUED, Instant.parse("2026-03-26T10:15:30Z"), null, 0, 5, "corr-find", Instant.parse("2026-03-26T10:15:00Z"));

        assertThat(repository.findById(taskId))
                .hasValueSatisfying(task -> {
                    assertThat(task.id()).isEqualTo(taskId);
                    assertThat(task.status()).isEqualTo(TaskStatus.QUEUED);
                    assertThat(task.taskType()).isEqualTo("sleep");
                    assertThat(task.payload()).isEqualTo(jsonNode("{\"durationMs\":5000}"));
                    assertThat(task.correlationId()).isEqualTo("corr-find");
                    assertThat(task.updatedAt()).isEqualTo(Instant.parse("2026-03-26T10:15:00Z"));
                    assertThat(task.dueNow()).isTrue();
                    assertThat(task.leaseActive()).isFalse();
                });
    }

    @Test
    void findByIdExposesDbAuthoredDueAndLeaseFlags() {
        long futureTask = insertReadyTask(TaskStatus.QUEUED, Instant.now().plusSeconds(30), null, 0, 5, "corr-future-flags", Instant.now().minusSeconds(60));
        long leasedRunningTask = insertRunningTask("worker-1", Instant.now().plusSeconds(30), 1, 5, "corr-lease-flags", Instant.now().minusSeconds(60));

        assertThat(repository.findById(futureTask))
                .hasValueSatisfying(task -> {
                    assertThat(task.dueNow()).isFalse();
                    assertThat(task.leaseActive()).isFalse();
                });

        assertThat(repository.findById(leasedRunningTask))
                .hasValueSatisfying(task -> {
                    assertThat(task.dueNow()).isTrue();
                    assertThat(task.leaseActive()).isTrue();
                });
    }

    @Test
    void acquireForExecutionTransitionsRunnableTaskToRunningAndIncrementsAttempts() {
        Instant originalUpdatedAt = Instant.parse("2026-03-26T10:15:00Z");
        long taskId = insertReadyTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), null, 0, 5, "corr-acquire", originalUpdatedAt);

        Optional<WorkerTaskRecord> acquiredTask = repository.acquireForExecution(taskId, "worker-1", 30);

        assertThat(acquiredTask)
                .hasValueSatisfying(task -> {
                    assertThat(task.status()).isEqualTo(TaskStatus.RUNNING);
                    assertThat(task.attempts()).isEqualTo(1);
                    assertThat(task.leaseOwner()).isEqualTo("worker-1");
                    assertThat(task.leaseExpiresAt()).isNotNull();
                    assertThat(task.heartbeatAt()).isNotNull();
                    assertThat(task.startedAt()).isNotNull();
                    assertThat(task.finishedAt()).isNull();
                    assertThat(task.dispatchedAt()).isNull();
                    assertThat(task.updatedAt()).isAfter(originalUpdatedAt);
                });
    }

    @Test
    void acquireForExecutionDoesNotRequireDispatchMarker() {
        long apiImmediateTask = insertReadyTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), null, 0, 5, "corr-no-marker", Instant.now().minusSeconds(60));
        long schedulerClaimedTask = insertReadyTask(TaskStatus.RETRYING, Instant.now().minusSeconds(20), Instant.now().minusSeconds(5), 1, 5, "corr-with-marker", Instant.now().minusSeconds(60));

        assertThat(repository.acquireForExecution(apiImmediateTask, "worker-api", 30)).isPresent();
        assertThat(repository.acquireForExecution(schedulerClaimedTask, "worker-scheduler", 30)).isPresent();
    }

    @Test
    void acquireForExecutionReturnsEmptyForNonRunnableRows() {
        long futureTask = insertReadyTask(TaskStatus.QUEUED, Instant.now().plusSeconds(30), null, 0, 5, "corr-future", Instant.now().minusSeconds(60));
        long exhaustedTask = insertReadyTask(TaskStatus.RETRYING, Instant.now().minusSeconds(30), null, 5, 5, "corr-exhausted", Instant.now().minusSeconds(60));
        long runningTask = insertRunningTask("worker-1", Instant.now().plusSeconds(30), 1, 5, "corr-running", Instant.now().minusSeconds(60));
        long alreadyLeasedQueuedTask = insertQueuedTaskWithActiveLease(Instant.now().minusSeconds(30), 0, 5, "corr-already-leased");

        assertThat(repository.acquireForExecution(futureTask, "worker-a", 30)).isEmpty();
        assertThat(repository.acquireForExecution(exhaustedTask, "worker-b", 30)).isEmpty();
        assertThat(repository.acquireForExecution(runningTask, "worker-c", 30)).isEmpty();
        assertThat(repository.acquireForExecution(alreadyLeasedQueuedTask, "worker-d", 30)).isEmpty();

        assertThat(repository.findById(futureTask)).hasValueSatisfying(task -> assertThat(task.attempts()).isZero());
        assertThat(repository.findById(exhaustedTask)).hasValueSatisfying(task -> assertThat(task.attempts()).isEqualTo(5));
        assertThat(repository.findById(runningTask)).hasValueSatisfying(task -> assertThat(task.leaseOwner()).isEqualTo("worker-1"));
    }

    @Test
    void b2StartExecutionTransitionsRunnableTaskToRunningWithoutLease() {
        Instant originalUpdatedAt = Instant.parse("2026-03-26T10:15:00Z");
        long taskId = insertReadyTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), Instant.now().minusSeconds(5), 0, 5, "corr-b2-start", originalUpdatedAt);

        assertThat(repository.b2StartExecution(taskId))
                .hasValueSatisfying(task -> {
                    assertThat(task.status()).isEqualTo(TaskStatus.RUNNING);
                    assertThat(task.attempts()).isEqualTo(1);
                    assertThat(task.leaseOwner()).isNull();
                    assertThat(task.leaseExpiresAt()).isNull();
                    assertThat(task.heartbeatAt()).isNull();
                    assertThat(task.startedAt()).isNotNull();
                    assertThat(task.finishedAt()).isNull();
                    assertThat(task.dispatchedAt()).isNull();
                    assertThat(task.updatedAt()).isAfter(originalUpdatedAt);
                });
    }

    @Test
    void b2StartExecutionIgnoresExistingLeaseFieldsAndClearsThem() {
        long taskId = insertQueuedTaskWithActiveLease(Instant.now().minusSeconds(30), 0, 5, "corr-b2-start-clears-lease");

        assertThat(repository.b2StartExecution(taskId))
                .hasValueSatisfying(task -> {
                    assertThat(task.status()).isEqualTo(TaskStatus.RUNNING);
                    assertThat(task.attempts()).isEqualTo(1);
                    assertThat(task.leaseOwner()).isNull();
                    assertThat(task.leaseExpiresAt()).isNull();
                    assertThat(task.heartbeatAt()).isNull();
                    assertThat(task.startedAt()).isNotNull();
                    assertThat(task.dispatchedAt()).isNull();
                });
    }

    @Test
    void b2StartExecutionReturnsEmptyForRunningRowsWithoutIncrementingAttemptsAgain() {
        long taskId = insertRunningTask(null, null, 1, 5, "corr-b2-running", Instant.now().minusSeconds(60));

        assertThat(repository.b2StartExecution(taskId)).isEmpty();
        assertThat(repository.findById(taskId)).hasValueSatisfying(task -> assertThat(task.attempts()).isEqualTo(1));
    }

    @Test
    void renewLeaseRequiresMatchingOwnerAndUnexpiredLease() {
        long renewableTask = insertRunningTask("worker-1", Instant.now().plusSeconds(30), 1, 5, "corr-renew", Instant.now().minusSeconds(60));
        long expiredTask = insertRunningTask("worker-2", Instant.now().minusSeconds(5), 1, 5, "corr-expired-renew", Instant.now().minusSeconds(60));
        Instant beforeRenewal = Instant.now();

        assertThat(repository.renewLease(renewableTask, "worker-1", 30))
                .hasValueSatisfying(task -> {
                    assertThat(task.status()).isEqualTo(TaskStatus.RUNNING);
                    assertThat(task.leaseExpiresAt()).isAfter(beforeRenewal.plusSeconds(20));
                    assertThat(task.heartbeatAt()).isNotNull();
                });
        assertThat(repository.renewLease(renewableTask, "worker-wrong", 30)).isEmpty();
        assertThat(repository.renewLease(expiredTask, "worker-2", 30)).isEmpty();
    }

    @Test
    void finalizeSuccessRequiresMatchingOwnerAndUnexpiredLeaseAndClearsLeaseFields() {
        long taskId = insertRunningTask("worker-1", Instant.now().plusSeconds(30), 2, 5, "corr-success", Instant.now().minusSeconds(60));

        assertThat(repository.finalizeSuccess(taskId, "worker-1", jsonNode("{\"sleptMs\":5000}")))
                .hasValueSatisfying(task -> {
                    assertThat(task.status()).isEqualTo(TaskStatus.SUCCEEDED);
                    assertThat(task.result()).isEqualTo(jsonNode("{\"sleptMs\":5000}"));
                    assertThat(task.attempts()).isEqualTo(2);
                    assertThat(task.leaseOwner()).isNull();
                    assertThat(task.leaseExpiresAt()).isNull();
                    assertThat(task.heartbeatAt()).isNull();
                    assertThat(task.finishedAt()).isNotNull();
                    assertThat(task.lastError()).isNull();
                    assertThat(task.deadReason()).isNull();
                });
    }

    @Test
    void finalizeSuccessReturnsEmptyForWrongOwnerOrExpiredLease() {
        long wrongOwnerTask = insertRunningTask("worker-1", Instant.now().plusSeconds(30), 1, 5, "corr-wrong-owner", Instant.now().minusSeconds(60));
        long expiredTask = insertRunningTask("worker-2", Instant.now().minusSeconds(5), 1, 5, "corr-expired-finalise", Instant.now().minusSeconds(60));

        assertThat(repository.finalizeSuccess(wrongOwnerTask, "worker-other", jsonNode("{\"ok\":true}"))).isEmpty();
        assertThat(repository.finalizeSuccess(expiredTask, "worker-2", jsonNode("{\"ok\":true}"))).isEmpty();
    }

    @Test
    void b2FinalizeSuccessRequiresRunningAndClearsLeaseFields() {
        long taskId = insertRunningTask("worker-existing", Instant.now().plusSeconds(30), 2, 5, "corr-b2-success", Instant.now().minusSeconds(60));

        assertThat(repository.b2FinalizeSuccess(taskId, jsonNode("{\"sleptMs\":5000}")))
                .hasValueSatisfying(task -> {
                    assertThat(task.status()).isEqualTo(TaskStatus.SUCCEEDED);
                    assertThat(task.result()).isEqualTo(jsonNode("{\"sleptMs\":5000}"));
                    assertThat(task.attempts()).isEqualTo(2);
                    assertThat(task.leaseOwner()).isNull();
                    assertThat(task.leaseExpiresAt()).isNull();
                    assertThat(task.heartbeatAt()).isNull();
                    assertThat(task.finishedAt()).isNotNull();
                    assertThat(task.dispatchedAt()).isNull();
                });
    }

    @Test
    void transitionToRetryingClearsLeaseFieldsAndSetsScheduledTime() {
        long taskId = insertRunningTask("worker-1", Instant.now().plusSeconds(30), 2, 5, "corr-retry", Instant.now().minusSeconds(60));
        Instant beforeTransition = Instant.now();

        assertThat(repository.transitionToRetrying(taskId, "worker-1", 1000L, "transient boom"))
                .hasValueSatisfying(task -> {
                    Instant afterTransition = Instant.now();
                    assertThat(task.status()).isEqualTo(TaskStatus.RETRYING);
                    assertThat(task.scheduledTime()).isAfter(beforeTransition.plusMillis(500));
                    assertThat(task.scheduledTime()).isBefore(afterTransition.plusSeconds(2));
                    assertThat(task.lastError()).isEqualTo("transient boom");
                    assertThat(task.deadReason()).isNull();
                    assertThat(task.leaseOwner()).isNull();
                    assertThat(task.leaseExpiresAt()).isNull();
                    assertThat(task.heartbeatAt()).isNull();
                    assertThat(task.finishedAt()).isNull();
                    assertThat(task.dispatchedAt()).isNull();
                });
    }

    @Test
    void transitionToDeadClearsLeaseFieldsAndSetsDeadReason() {
        long taskId = insertRunningTask("worker-1", Instant.now().plusSeconds(30), 5, 5, "corr-dead", Instant.now().minusSeconds(60));

        assertThat(repository.transitionToDead(taskId, "worker-1", DeadReason.MAX_RETRIES_EXCEEDED, "fatal boom"))
                .hasValueSatisfying(task -> {
                    assertThat(task.status()).isEqualTo(TaskStatus.DEAD);
                    assertThat(task.deadReason()).isEqualTo(DeadReason.MAX_RETRIES_EXCEEDED);
                    assertThat(task.lastError()).isEqualTo("fatal boom");
                    assertThat(task.leaseOwner()).isNull();
                    assertThat(task.leaseExpiresAt()).isNull();
                    assertThat(task.heartbeatAt()).isNull();
                    assertThat(task.finishedAt()).isNotNull();
                    assertThat(task.dispatchedAt()).isNull();
                });
    }

    @Test
    void b2TransitionToRetryingClearsLeaseFieldsAndSetsScheduledTime() {
        long taskId = insertRunningTask("worker-existing", Instant.now().plusSeconds(30), 2, 5, "corr-b2-retry", Instant.now().minusSeconds(60));
        Instant beforeTransition = Instant.now();

        assertThat(repository.b2TransitionToRetrying(taskId, 1000L, "transient boom"))
                .hasValueSatisfying(task -> {
                    Instant afterTransition = Instant.now();
                    assertThat(task.status()).isEqualTo(TaskStatus.RETRYING);
                    assertThat(task.scheduledTime()).isAfter(beforeTransition.plusMillis(500));
                    assertThat(task.scheduledTime()).isBefore(afterTransition.plusSeconds(2));
                    assertThat(task.lastError()).isEqualTo("transient boom");
                    assertThat(task.deadReason()).isNull();
                    assertThat(task.leaseOwner()).isNull();
                    assertThat(task.leaseExpiresAt()).isNull();
                    assertThat(task.heartbeatAt()).isNull();
                    assertThat(task.dispatchedAt()).isNull();
                });
    }

    @Test
    void b2TransitionToDeadClearsLeaseFieldsAndSetsDeadReason() {
        long taskId = insertRunningTask("worker-existing", Instant.now().plusSeconds(30), 5, 5, "corr-b2-dead", Instant.now().minusSeconds(60));

        assertThat(repository.b2TransitionToDead(taskId, DeadReason.MAX_RETRIES_EXCEEDED, "fatal boom"))
                .hasValueSatisfying(task -> {
                    assertThat(task.status()).isEqualTo(TaskStatus.DEAD);
                    assertThat(task.deadReason()).isEqualTo(DeadReason.MAX_RETRIES_EXCEEDED);
                    assertThat(task.lastError()).isEqualTo("fatal boom");
                    assertThat(task.leaseOwner()).isNull();
                    assertThat(task.leaseExpiresAt()).isNull();
                    assertThat(task.heartbeatAt()).isNull();
                    assertThat(task.finishedAt()).isNotNull();
                    assertThat(task.dispatchedAt()).isNull();
                });
    }

    private long insertReadyTask(
            TaskStatus status,
            Instant scheduledTime,
            Instant dispatchedAt,
            int attempts,
            int maxRetries,
            String correlationId,
            Instant updatedAt) {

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
                "{\"durationMs\":5000}",
                attempts,
                maxRetries,
                timestamp(scheduledTime),
                timestamp(dispatchedAt),
                correlationId,
                correlationId + "-idem",
                timestamp(updatedAt),
                timestamp(updatedAt));
    }

    private long insertRunningTask(String leaseOwner, Instant leaseExpiresAt, int attempts, int maxRetries, String correlationId, Instant updatedAt) {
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
                    lease_owner,
                    lease_expires_at,
                    heartbeat_at,
                    started_at,
                    created_at,
                    updated_at
                ) VALUES (
                    'RUNNING',
                    'sleep',
                    CAST(? AS jsonb),
                    ?,
                    ?,
                    NOW(),
                    ?,
                    ?,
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
                "{\"durationMs\":5000}",
                attempts,
                maxRetries,
                correlationId,
                correlationId + "-idem",
                leaseOwner,
                timestamp(leaseExpiresAt),
                timestamp(leaseExpiresAt == null ? null : leaseExpiresAt.minusSeconds(5)),
                timestamp(updatedAt.plusSeconds(10)),
                timestamp(updatedAt),
                timestamp(updatedAt));
    }

    private long insertQueuedTaskWithActiveLease(Instant scheduledTime, int attempts, int maxRetries, String correlationId) {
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
                    lease_owner,
                    lease_expires_at,
                    heartbeat_at,
                    created_at,
                    updated_at
                ) VALUES (
                    'QUEUED',
                    'sleep',
                    CAST(? AS jsonb),
                    ?,
                    ?,
                    ?,
                    ?,
                    ?,
                    'worker-existing',
                    ?,
                    ?,
                    NOW(),
                    NOW()
                )
                RETURNING id
                """,
                Long.class,
                "{\"durationMs\":5000}",
                attempts,
                maxRetries,
                timestamp(scheduledTime),
                correlationId,
                correlationId + "-idem",
                timestamp(Instant.now().plusSeconds(30)),
                timestamp(Instant.now().plusSeconds(25)));
    }

    private Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private JsonNode jsonNode(String value) {
        try {
            return TaskJsonSupport.newObjectMapper().readTree(value);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid test JSON: " + value, exception);
        }
    }
}
