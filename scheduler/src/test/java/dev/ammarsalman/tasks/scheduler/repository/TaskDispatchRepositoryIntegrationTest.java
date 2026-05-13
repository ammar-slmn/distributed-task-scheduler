package dev.ammarsalman.tasks.scheduler.repository;

import static dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport.registerDatasourceAndDbEnv;
import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@JdbcTest(properties = {"spring.task.scheduling.enabled=false", "spring.flyway.enabled=false"})
@Testcontainers(disabledWithoutDocker = true)
@Import(TaskDispatchRepository.class)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class TaskDispatchRepositoryIntegrationTest {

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
    private PlatformTransactionManager transactionManager;

    @Test
    void claimDueTasksReturnsOnlyDueQueuedAndRetryingRows() {
        long dueQueued = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), null, "corr-due-queued");
        long dueRetrying = insertTask(TaskStatus.RETRYING, Instant.now().minusSeconds(20), null, "corr-due-retrying");
        insertTask(TaskStatus.QUEUED, Instant.now().plusSeconds(30), null, "corr-future");
        insertTask(TaskStatus.RUNNING, Instant.now().minusSeconds(10), null, "corr-running");
        insertTask(TaskStatus.SUCCEEDED, Instant.now().minusSeconds(10), null, "corr-succeeded");

        List<DispatchableTaskRecord> claimedTasks = repository.claimDueTasks(10);

        assertThat(claimedTasks)
                .extracting(DispatchableTaskRecord::id)
                .containsExactly(dueQueued, dueRetrying);
        assertThat(claimedTasks)
                .extracting(DispatchableTaskRecord::status)
                .containsExactly(TaskStatus.QUEUED, TaskStatus.RETRYING);
        assertThat(claimedTasks).allMatch(task -> task.dispatchedAt() != null);
    }

    @Test
    void claimDueTasksExcludesAlreadyDispatchedRows() {
        insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), Instant.now().minusSeconds(5), "corr-dispatched");
        long dueQueued = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(20), null, "corr-due");

        List<DispatchableTaskRecord> claimedTasks = repository.claimDueTasks(10);

        assertThat(claimedTasks)
                .extracting(DispatchableTaskRecord::id)
                .containsExactly(dueQueued);
        assertThat(claimedTasks).allMatch(task -> task.dispatchedAt() != null);
    }

    @Test
    void claimDueTasksRespectsBatchSize() {
        insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), null, "corr-1");
        insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(25), null, "corr-2");
        insertTask(TaskStatus.RETRYING, Instant.now().minusSeconds(20), null, "corr-3");

        List<DispatchableTaskRecord> claimedTasks = repository.claimDueTasks(2);

        assertThat(claimedTasks).hasSize(2);
    }

    @Test
    void claimDueTasksReturnsRowsInStableScheduledTimeThenIdOrder() {
        long first = insertTask(TaskStatus.QUEUED, Instant.parse("2026-03-26T10:15:00Z"), null, "corr-first");
        long second = insertTask(TaskStatus.QUEUED, Instant.parse("2026-03-26T10:15:00Z"), null, "corr-second");
        long third = insertTask(TaskStatus.RETRYING, Instant.parse("2026-03-26T10:16:00Z"), null, "corr-third");

        List<DispatchableTaskRecord> claimedTasks = repository.claimDueTasks(10);

        assertThat(claimedTasks)
                .extracting(DispatchableTaskRecord::id)
                .containsExactly(first, second, third);
    }

    @Test
    void claimDueTasksSetsDurableDispatchMarkerAndPreventsImmediateReclaim() {
        long taskOne = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), null, "corr-claim-once-1");
        long taskTwo = insertTask(TaskStatus.RETRYING, Instant.now().minusSeconds(20), null, "corr-claim-once-2");

        List<DispatchableTaskRecord> firstClaim = repository.claimDueTasks(10);
        List<DispatchableTaskRecord> secondClaim = repository.claimDueTasks(10);

        assertThat(firstClaim)
                .extracting(DispatchableTaskRecord::id)
                .containsExactly(taskOne, taskTwo);
        assertThat(firstClaim).allMatch(task -> task.dispatchedAt() != null);
        assertThat(secondClaim).isEmpty();
        assertThat(repository.findById(taskOne)).hasValueSatisfying(task -> assertThat(task.dispatchedAt()).isNotNull());
        assertThat(repository.findById(taskTwo)).hasValueSatisfying(task -> assertThat(task.dispatchedAt()).isNotNull());
    }

    @Test
    void findByIdReturnsDispatchableTaskRow() {
        long taskId = insertTask(TaskStatus.QUEUED, Instant.parse("2026-03-26T10:15:30Z"), null, "corr-find");

        assertThat(repository.findById(taskId))
                .hasValueSatisfying(task -> {
                    assertThat(task.id()).isEqualTo(taskId);
                    assertThat(task.status()).isEqualTo(TaskStatus.QUEUED);
                    assertThat(task.taskType()).isEqualTo("sleep");
                    assertThat(task.correlationId()).isEqualTo("corr-find");
                    assertThat(task.dispatchedAt()).isNull();
                });
    }

    @Test
    void findByIdReturnsEmptyWhenTaskDoesNotExist() {
        assertThat(repository.findById(999_999L)).isEmpty();
    }

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void claimDueTasksDoesNotDoubleClaimRowsAcrossConcurrentClaimers() throws Exception {
        long taskOne = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(30), null, "corr-concurrent-1");
        long taskTwo = insertTask(TaskStatus.QUEUED, Instant.now().minusSeconds(25), null, "corr-concurrent-2");
        long taskThree = insertTask(TaskStatus.RETRYING, Instant.now().minusSeconds(20), null, "corr-concurrent-3");
        long taskFour = insertTask(TaskStatus.RETRYING, Instant.now().minusSeconds(15), null, "corr-concurrent-4");

        TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);
        CountDownLatch claimStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstClaim = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try {
            Future<List<DispatchableTaskRecord>> firstClaimFuture = executor.submit(() -> transactionTemplate.execute(status -> {
                List<DispatchableTaskRecord> firstClaim = repository.claimDueTasks(2);
                claimStarted.countDown();
                await(releaseFirstClaim);
                return firstClaim;
            }));

            assertThat(claimStarted.await(5, TimeUnit.SECONDS)).isTrue();

            List<DispatchableTaskRecord> secondClaim = transactionTemplate.execute(status -> repository.claimDueTasks(2));
            releaseFirstClaim.countDown();
            List<DispatchableTaskRecord> firstClaim = firstClaimFuture.get(5, TimeUnit.SECONDS);

            assertThat(firstClaim).extracting(DispatchableTaskRecord::id).containsExactly(taskOne, taskTwo);
            assertThat(secondClaim).extracting(DispatchableTaskRecord::id).containsExactly(taskThree, taskFour);

            Set<Long> claimedIds = java.util.stream.Stream.concat(firstClaim.stream(), secondClaim.stream())
                    .map(DispatchableTaskRecord::id)
                    .collect(Collectors.toSet());
            assertThat(claimedIds).containsExactlyInAnyOrder(taskOne, taskTwo, taskThree, taskFour);
        } finally {
            releaseFirstClaim.countDown();
            executor.shutdownNow();
        }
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
                timestamp(scheduledTime),
                timestamp(dispatchedAt),
                correlationId,
                correlationId + "-idem");
    }

    private Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for concurrent claim coordination");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for concurrent claim coordination", exception);
        }
    }
}
