package dev.ammarsalman.tasks.api.repository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.ammarsalman.tasks.common.DeadReason;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import org.flywaydb.core.Flyway;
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
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@JdbcTest
@Testcontainers(disabledWithoutDocker = true)
@Import(TaskRecordRepository.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class TaskRecordRepositoryIntegrationTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper().registerModule(new JavaTimeModule());
    private static final Path MIGRATIONS_PATH = resolveMigrationsPath();

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("tasks")
            .withUsername("tasks")
            .withPassword("tasks");

    @DynamicPropertySource
    static void configureDataSource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name", postgres::getDriverClassName);
    }

    @BeforeAll
    static void migrateSchema() {
        Flyway.configure()
                .dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                .locations("filesystem:" + MIGRATIONS_PATH)
                .load()
                .migrate();
    }

    @Autowired
    private TaskRecordRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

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

    private static Path resolveMigrationsPath() {
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            Path candidate = current.resolve("infra").resolve("db").resolve("migrations");
            if (Files.isDirectory(candidate)) {
                return candidate;
            }
            current = current.getParent();
        }

        throw new IllegalStateException("Could not locate infra/db/migrations from the current module path");
    }
}
