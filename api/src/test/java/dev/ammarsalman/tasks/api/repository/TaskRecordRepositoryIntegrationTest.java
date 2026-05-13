package dev.ammarsalman.tasks.api.repository;

import static dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport.registerDatasourceAndDbEnv;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@JdbcTest(properties = "spring.flyway.enabled=false")
@Testcontainers(disabledWithoutDocker = true)
@Import(TaskRecordRepository.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class TaskRecordRepositoryIntegrationTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper().registerModule(new JavaTimeModule());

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
    private TaskRecordRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private DataSource dataSource;

    @Test
    void insertPersistsTaskAndReturnsStoredRecord() {
        Instant scheduledTime = Instant.parse("2026-03-26T10:15:30Z");

        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                scheduledTime,
                "idem-123",
                "corr-123",
                5));

        assertThat(storedTask.id()).isPositive();
        assertThat(storedTask.taskType()).isEqualTo("sleep");
        assertThat(storedTask.status().name()).isEqualTo("QUEUED");
        assertThat(storedTask.payload()).isEqualTo(jsonNode("{" + "\"durationMs\":5000}"));
        assertThat(storedTask.result()).isNull();
        assertThat(storedTask.attempts()).isZero();
        assertThat(storedTask.maxRetries()).isEqualTo(5);
        assertThat(storedTask.requestedScheduledTime()).isEqualTo(scheduledTime);
        assertThat(storedTask.scheduledTime()).isEqualTo(scheduledTime);
        assertThat(storedTask.idempotencyKey()).isEqualTo("idem-123");
        assertThat(storedTask.correlationId()).isEqualTo("corr-123");
        assertThat(storedTask.createdAt()).isNotNull();
        assertThat(storedTask.updatedAt()).isNotNull();
        assertThat(storedTask.updatedAt().truncatedTo(ChronoUnit.MILLIS))
                .isEqualTo(storedTask.createdAt().truncatedTo(ChronoUnit.MILLIS));

        Integer persistedRows = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM tasks WHERE id = ?", Integer.class, storedTask.id());
        assertThat(persistedRows).isEqualTo(1);
    }

    @Test
    void insertNormalizesImmediateSchedulingInsideDatabase() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                null,
                "idem-immediate",
                "corr-immediate",
                5));

        assertThat(storedTask.requestedScheduledTime()).isNull();
        assertThat(storedTask.scheduledTime()).isEqualTo(storedTask.createdAt());
    }

    @Test
    void findByIdReturnsStoredPayloadAndResult() {
        long taskId = jdbcTemplate.queryForObject(
                """
                INSERT INTO tasks (
                    status,
                    task_type,
                    payload,
                    result,
                    attempts,
                    max_retries,
                    requested_scheduled_time,
                    scheduled_time,
                    idempotency_key,
                    correlation_id,
                    last_error,
                    dead_reason,
                    started_at,
                    finished_at
                ) VALUES (
                    'DEAD',
                    ?,
                    CAST(? AS jsonb),
                    CAST(? AS jsonb),
                    ?,
                    ?,
                    CAST(? AS timestamptz),
                    CAST(? AS timestamptz),
                    ?,
                    ?,
                    ?,
                    ?,
                    CAST(? AS timestamptz),
                    CAST(? AS timestamptz)
                )
                RETURNING id
                """,
                Long.class,
                "sleep",
                "{\"durationMs\":5000}",
                "{\"success\":true}",
                1,
                5,
                "2026-03-26T10:15:30Z",
                "2026-03-26T10:15:30Z",
                "idem-lookup",
                "corr-lookup",
                    "cancelled by user",
                    "CANCELLED",
                    "2026-03-26T10:16:00Z",
                    "2026-03-26T10:17:00Z");

        Optional<StoredTaskRecord> storedTask = repository.findById(taskId);

        assertThat(storedTask).isPresent();
        assertThat(storedTask.orElseThrow().result()).isEqualTo(jsonNode("{" + "\"success\":true}"));
        assertThat(storedTask.orElseThrow().payload()).isEqualTo(jsonNode("{" + "\"durationMs\":5000}"));
        assertThat(storedTask.orElseThrow().lastError()).isEqualTo("cancelled by user");
        assertThat(storedTask.orElseThrow().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(storedTask.orElseThrow().requestedScheduledTime()).isEqualTo(Instant.parse("2026-03-26T10:15:30Z"));
    }

    @Test
    void findByIdReturnsEmptyWhenTaskDoesNotExist() {
        assertThat(repository.findById(999_999L)).isEmpty();
    }

    @Test
    void findByIdempotencyKeyReturnsStoredTask() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-find",
                "corr-find",
                5));

        Optional<StoredTaskRecord> foundTask = repository.findByIdempotencyKey("idem-find");

        assertThat(foundTask).isPresent();
        assertThat(foundTask.orElseThrow().id()).isEqualTo(storedTask.id());
        assertThat(foundTask.orElseThrow().correlationId()).isEqualTo("corr-find");
        assertThat(foundTask.orElseThrow().requestedScheduledTime()).isEqualTo(Instant.parse("2026-03-26T10:15:30Z"));
    }

    @Test
    void markDispatchedSetsTimestampAndReturnsUpdatedRow() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-dispatch",
                "corr-dispatch",
                5));

        Optional<StoredTaskRecord> dispatchedTask = repository.markDispatched(storedTask.id());

        assertThat(dispatchedTask).isPresent();
        assertThat(dispatchedTask.orElseThrow().dispatchedAt()).isNotNull();
        assertThat(dispatchedTask.orElseThrow().dispatchedAt()).isAfterOrEqualTo(dispatchedTask.orElseThrow().createdAt());
        assertThat(dispatchedTask.orElseThrow().updatedAt()).isAfterOrEqualTo(dispatchedTask.orElseThrow().createdAt());
    }

    @Test
    void markDispatchedReturnsEmptyWhenTaskAlreadyHasDispatchTimestamp() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-already-dispatched",
                "corr-already-dispatched",
                5));

        repository.markDispatched(storedTask.id());

        Optional<StoredTaskRecord> secondUpdate = repository.markDispatched(storedTask.id());

        assertThat(secondUpdate).isEmpty();
    }

    @Test
    void markDispatchedReturnsEmptyForCancelledTaskWithoutMutatingRow() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancelled-dispatch-guard",
                "corr-cancelled-dispatch-guard",
                5));

        Optional<TaskCancelDecision> cancelledTask = repository.cancel(storedTask.id());
        Optional<StoredTaskRecord> markDispatchedResult = repository.markDispatched(storedTask.id());
        StoredTaskRecord persistedTask = repository.findById(storedTask.id()).orElseThrow();

        assertThat(cancelledTask).isPresent();
        assertThat(cancelledTask.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.CANCELLED_NOW);
        assertThat(markDispatchedResult).isEmpty();
        assertThat(persistedTask.status()).isEqualTo(TaskStatus.DEAD);
        assertThat(persistedTask.deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(persistedTask.dispatchedAt()).isNull();
    }

    @Test
    void markDispatchedReturnsEmptyForSucceededTask() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-succeeded-dispatch-guard",
                "corr-succeeded-dispatch-guard",
                5));

        jdbcTemplate.update(
                "UPDATE tasks SET status = 'SUCCEEDED', result = CAST(? AS jsonb), finished_at = ? WHERE id = ?",
                "{\"success\":true}",
                timestamp(Instant.parse("2026-03-26T10:20:30Z")),
                storedTask.id());

        Optional<StoredTaskRecord> markDispatchedResult = repository.markDispatched(storedTask.id());

        assertThat(markDispatchedResult).isEmpty();
        assertThat(repository.findById(storedTask.id())).isPresent();
        assertThat(repository.findById(storedTask.id()).orElseThrow().status()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(repository.findById(storedTask.id()).orElseThrow().dispatchedAt()).isNull();
    }

    @Test
    void cancelTransitionsQueuedTaskToCancelled() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-queued",
                "corr-cancel-queued",
                5));

        Optional<TaskCancelDecision> cancelledTask = repository.cancel(storedTask.id());

        assertThat(cancelledTask).isPresent();
        assertThat(cancelledTask.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.CANCELLED_NOW);
        assertThat(cancelledTask.orElseThrow().task().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(cancelledTask.orElseThrow().task().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(cancelledTask.orElseThrow().task().finishedAt()).isNotNull();
        assertThat(cancelledTask.orElseThrow().task().leaseOwner()).isNull();
        assertThat(cancelledTask.orElseThrow().task().leaseExpiresAt()).isNull();
        assertThat(cancelledTask.orElseThrow().task().heartbeatAt()).isNull();
        assertThat(cancelledTask.orElseThrow().task().result()).isNull();
        assertThat(cancelledTask.orElseThrow().task().dispatchedAt()).isNull();
        assertThat(cancelledTask.orElseThrow().task().lastError()).isNull();
    }

    @Test
    void cancelClearsDispatchMarkerForClaimedQueuedTask() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-claimed-queued",
                "corr-cancel-claimed-queued",
                5));

        jdbcTemplate.update(
                "UPDATE tasks SET dispatched_at = ? WHERE id = ?",
                timestamp(Instant.parse("2026-03-26T10:16:00Z")),
                storedTask.id());

        Optional<TaskCancelDecision> cancelledTask = repository.cancel(storedTask.id());

        assertThat(cancelledTask).isPresent();
        assertThat(cancelledTask.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.CANCELLED_NOW);
        assertThat(cancelledTask.orElseThrow().task().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(cancelledTask.orElseThrow().task().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(cancelledTask.orElseThrow().task().dispatchedAt()).isNull();
    }

    @Test
    void cancelTransitionsRetryingTaskToCancelledWithoutOverwritingLastError() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-retrying",
                "corr-cancel-retrying",
                5));

        jdbcTemplate.update(
                "UPDATE tasks SET status = 'RETRYING', attempts = ?, last_error = ? WHERE id = ?",
                2,
                "previous failure",
                storedTask.id());

        Optional<TaskCancelDecision> cancelledTask = repository.cancel(storedTask.id());

        assertThat(cancelledTask).isPresent();
        assertThat(cancelledTask.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.CANCELLED_NOW);
        assertThat(cancelledTask.orElseThrow().task().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(cancelledTask.orElseThrow().task().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(cancelledTask.orElseThrow().task().lastError()).isEqualTo("previous failure");
    }

    @Test
    void cancelTransitionsStaleRunningTaskToCancelledAndClearsLeaseFields() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-stale-running",
                "corr-cancel-stale-running",
                5));
        Instant dispatchedAt = Instant.parse("2026-03-26T10:16:00Z");
        Instant leaseExpiresAt = Instant.now().minus(30, ChronoUnit.SECONDS);
        Instant heartbeatAt = Instant.now().minus(45, ChronoUnit.SECONDS);
        Instant startedAt = Instant.parse("2026-03-26T10:16:30Z");

        jdbcTemplate.update(
                """
                UPDATE tasks
                SET status = 'RUNNING',
                    result = CAST(? AS jsonb),
                    dispatched_at = ?,
                    lease_owner = ?,
                    lease_expires_at = ?,
                    heartbeat_at = ?,
                    last_error = ?,
                    started_at = ?
                WHERE id = ?
                """,
                "{\"success\":true}",
                timestamp(dispatchedAt),
                "worker-1",
                timestamp(leaseExpiresAt),
                timestamp(heartbeatAt),
                "previous failure",
                timestamp(startedAt),
                storedTask.id());

        Optional<TaskCancelDecision> cancelledTask = repository.cancel(storedTask.id());

        assertThat(cancelledTask).isPresent();
        assertThat(cancelledTask.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.CANCELLED_NOW);
        assertThat(cancelledTask.orElseThrow().task().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(cancelledTask.orElseThrow().task().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(cancelledTask.orElseThrow().task().result()).isEqualTo(jsonNode("{" + "\"success\":true}"));
        assertThat(cancelledTask.orElseThrow().task().dispatchedAt()).isEqualTo(dispatchedAt);
        assertThat(cancelledTask.orElseThrow().task().lastError()).isEqualTo("previous failure");
        assertThat(cancelledTask.orElseThrow().task().leaseOwner()).isNull();
        assertThat(cancelledTask.orElseThrow().task().leaseExpiresAt()).isNull();
        assertThat(cancelledTask.orElseThrow().task().heartbeatAt()).isNull();
        assertThat(cancelledTask.orElseThrow().task().startedAt()).isEqualTo(startedAt);
        assertThat(cancelledTask.orElseThrow().task().finishedAt()).isNotNull();
    }

    @Test
    void cancelReturnsActiveRunningOutcomeForActiveRunningTask() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-active-running",
                "corr-cancel-active-running",
                5));

        jdbcTemplate.update(
                "UPDATE tasks SET status = 'RUNNING', lease_owner = ?, lease_expires_at = ?, heartbeat_at = ? WHERE id = ?",
                "worker-1",
                timestamp(Instant.now().plus(5, ChronoUnit.MINUTES)),
                timestamp(Instant.now()),
                storedTask.id());

        Optional<TaskCancelDecision> cancelledTask = repository.cancel(storedTask.id());

        assertThat(cancelledTask).isPresent();
        assertThat(cancelledTask.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.ACTIVE_RUNNING);
        assertThat(cancelledTask.orElseThrow().task().status()).isEqualTo(TaskStatus.RUNNING);
    }

    @Test
    void cancelReturnsAlreadyCancelledOutcomeForAlreadyCancelledTask() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-already-cancelled",
                "corr-cancel-already-cancelled",
                5));

        jdbcTemplate.update(
                "UPDATE tasks SET status = 'DEAD', dead_reason = 'CANCELLED', finished_at = ? WHERE id = ?",
                timestamp(Instant.parse("2026-03-26T10:20:30Z")),
                storedTask.id());

        assertThat(repository.cancel(storedTask.id())).isPresent();
        assertThat(repository.cancel(storedTask.id()).orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.ALREADY_CANCELLED);
    }

    @Test
    void cancelReturnsUnchangedTerminalOutcomeForSucceededTask() {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-succeeded",
                "corr-cancel-succeeded",
                5));

        jdbcTemplate.update(
                "UPDATE tasks SET status = 'SUCCEEDED', result = CAST(? AS jsonb), finished_at = ? WHERE id = ?",
                "{\"success\":true}",
                timestamp(Instant.parse("2026-03-26T10:20:30Z")),
                storedTask.id());

        Optional<TaskCancelDecision> cancelDecision = repository.cancel(storedTask.id());

        assertThat(cancelDecision).isPresent();
        assertThat(cancelDecision.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.UNCHANGED_TERMINAL);
        assertThat(cancelDecision.orElseThrow().task().status()).isEqualTo(TaskStatus.SUCCEEDED);
    }

    @Test
    void cancelReturnsEmptyWhenTaskDoesNotExist() {
        assertThat(repository.cancel(999_999L)).isEmpty();
    }

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void cancelUsesFinalCommittedActiveLeaseStateWhenWaitingOnLockedRow() throws Exception {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-lock-active",
                "corr-cancel-lock-active",
                5));
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            updateRunningLease(connection, storedTask.id(), Instant.now().plus(5, ChronoUnit.MINUTES));

            Future<Optional<TaskCancelDecision>> future = executor.submit(() -> repository.cancel(storedTask.id()));

            Thread.sleep(200);
            assertThat(future.isDone()).isFalse();

            connection.commit();

            Optional<TaskCancelDecision> cancelDecision = future.get(5, TimeUnit.SECONDS);
            assertThat(cancelDecision).isPresent();
            assertThat(cancelDecision.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.ACTIVE_RUNNING);
            assertThat(cancelDecision.orElseThrow().task().status()).isEqualTo(TaskStatus.RUNNING);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void cancelUsesFinalCommittedStaleLeaseStateWhenWaitingOnLockedRow() throws Exception {
        StoredTaskRecord storedTask = repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-cancel-lock-stale",
                "corr-cancel-lock-stale",
                5));
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            updateRunningLease(connection, storedTask.id(), Instant.now().minus(5, ChronoUnit.MINUTES));

            Future<Optional<TaskCancelDecision>> future = executor.submit(() -> repository.cancel(storedTask.id()));

            Thread.sleep(200);
            assertThat(future.isDone()).isFalse();

            connection.commit();

            Optional<TaskCancelDecision> cancelDecision = future.get(5, TimeUnit.SECONDS);
            assertThat(cancelDecision).isPresent();
            assertThat(cancelDecision.orElseThrow().outcome()).isEqualTo(TaskCancelOutcome.CANCELLED_NOW);
            assertThat(cancelDecision.orElseThrow().task().status()).isEqualTo(TaskStatus.DEAD);
            assertThat(cancelDecision.orElseThrow().task().deadReason()).isEqualTo(DeadReason.CANCELLED);
            assertThat(cancelDecision.orElseThrow().task().leaseOwner()).isNull();
            assertThat(cancelDecision.orElseThrow().task().leaseExpiresAt()).isNull();
            assertThat(cancelDecision.orElseThrow().task().heartbeatAt()).isNull();
            assertThat(cancelDecision.orElseThrow().task().updatedAt()).isAfterOrEqualTo(cancelDecision.orElseThrow().task().finishedAt());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void insertRejectsDuplicateIdempotencyKey() {
        repository.insert(new NewTaskRecord(
                "sleep",
                jsonNode("{" + "\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "dup-key",
                "corr-first",
                5));

        assertThatThrownBy(() -> repository.insert(new NewTaskRecord(
                        "sleep",
                        jsonNode("{" + "\"durationMs\":1000}"),
                        Instant.parse("2026-03-26T10:16:30Z"),
                        "dup-key",
                        "corr-second",
                        5)))
                .isInstanceOf(DuplicateKeyException.class);
    }

    private JsonNode jsonNode(String value) {
        try {
            return OBJECT_MAPPER.readTree(value);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Failed to parse JSON", exception);
        }
    }

    private Timestamp timestamp(Instant instant) {
        return Timestamp.from(instant);
    }

    private void updateRunningLease(Connection connection, long taskId, Instant leaseExpiresAt) throws Exception {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE tasks SET status = 'RUNNING', lease_owner = ?, lease_expires_at = ?, heartbeat_at = ? WHERE id = ?")) {
            statement.setString(1, "worker-1");
            statement.setTimestamp(2, timestamp(leaseExpiresAt));
            statement.setTimestamp(3, timestamp(leaseExpiresAt.minus(30, ChronoUnit.SECONDS)));
            statement.setLong(4, taskId);
            statement.executeUpdate();
        }
    }
}
