package dev.ammarsalman.tasks.api.integration;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.api.dto.ApiErrorResponse;
import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import java.sql.Timestamp;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers(disabledWithoutDocker = true)
class TaskApiIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("tasks")
            .withUsername("tasks")
            .withPassword("tasks");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name", postgres::getDriverClassName);
        registry.add("spring.flyway.enabled", () -> false);
        registry.add("MODE", () -> "HYBRID_LEASED");
        registry.add("MAX_RETRIES_DEFAULT", () -> "5");
        registry.add("DB_HOST", postgres::getHost);
        registry.add("DB_PORT", () -> Integer.toString(postgres.getMappedPort(5432)));
        registry.add("DB_NAME", postgres::getDatabaseName);
        registry.add("DB_USER", postgres::getUsername);
        registry.add("DB_PASSWORD", postgres::getPassword);
        registry.add("KAFKA_BOOTSTRAP_SERVERS", kafka::getBootstrapServers);
        registry.add("KAFKA_PRODUCER_RETRIES", () -> "3");
        registry.add("KAFKA_READY_TOPIC_PARTITIONS", () -> "1");
        registry.add("KAFKA_EVENTS_TOPIC_PARTITIONS", () -> "1");
        registry.add("KAFKA_DLQ_TOPIC_PARTITIONS", () -> "1");
        registry.add("KAFKA_TOPIC_REPLICATION_FACTOR", () -> "1");
    }

    @BeforeAll
    static void prepareInfrastructure() throws Exception {
        Flyway.configure()
                .dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                .locations("filesystem:" + resolveMigrationsPath())
                .load()
                .migrate();
        createTopics();
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void submitImmediateTaskCreatesRowAndPublishesEventAndReadyMessage() {
        String idempotencyKey = "idem-immediate-" + UUID.randomUUID();
        String correlationId = "corr-immediate-" + UUID.randomUUID();

        ResponseEntity<TaskView> response = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                idempotencyKey), correlationId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().scheduledTime()).isNull();
        assertThat(response.getBody().dispatchedAt()).isNotNull();
        assertThat(response.getBody().correlationId()).isEqualTo(correlationId);

        List<TaskEventMessage> events = consumeEvents(correlationId, 1, Duration.ofSeconds(10));
        List<ReadyTaskMessage> readyMessages = consumeReadyMessages(correlationId, 1, Duration.ofSeconds(10));

        assertThat(events).hasSize(1);
        assertThat(events.get(0).eventType()).isEqualTo(EventType.TASK_SUBMITTED);
        assertThat(readyMessages).hasSize(1);
        assertThat(readyMessages.get(0).taskId()).isEqualTo(response.getBody().id());
    }

    @Test
    void submitFutureTaskCreatesRowWithoutReadyPublish() {
        String idempotencyKey = "idem-future-" + UUID.randomUUID();
        String correlationId = "corr-future-" + UUID.randomUUID();
        Instant scheduledTime = Instant.now().plus(Duration.ofHours(2)).truncatedTo(ChronoUnit.MICROS);

        ResponseEntity<TaskView> response = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                scheduledTime,
                idempotencyKey), correlationId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().dispatchedAt()).isNull();
        assertThat(response.getBody().scheduledTime()).isEqualTo(scheduledTime);

        assertThat(consumeEvents(correlationId, 1, Duration.ofSeconds(10))).hasSize(1);
        assertThat(consumeReadyMessages(correlationId, 1, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void submitWithoutCorrelationHeaderGeneratesAndReusesCorrelationId() {
        String idempotencyKey = "idem-generated-correlation-" + UUID.randomUUID();

        ResponseEntity<TaskView> response = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                idempotencyKey), null);
        String generatedCorrelationId = response.getHeaders().getFirst("X-Correlation-Id");

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(generatedCorrelationId).isNotBlank();
        assertThat(response.getBody().correlationId()).isEqualTo(generatedCorrelationId);

        ResponseEntity<TaskView> getResponse = restTemplate.getForEntity("/tasks/{id}", TaskView.class, response.getBody().id());

        assertThat(getResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getResponse.getHeaders().getFirst("X-Correlation-Id")).isEqualTo(generatedCorrelationId);
        assertThat(getResponse.getBody()).isNotNull();
        assertThat(getResponse.getBody().correlationId()).isEqualTo(generatedCorrelationId);

        List<TaskEventMessage> events = consumeEvents(generatedCorrelationId, 1, Duration.ofSeconds(10));
        List<ReadyTaskMessage> readyMessages = consumeReadyMessages(generatedCorrelationId, 1, Duration.ofSeconds(10));

        assertThat(events).hasSize(1);
        assertThat(events.get(0).correlationId()).isEqualTo(generatedCorrelationId);
        assertThat(readyMessages).hasSize(1);
        assertThat(readyMessages.get(0).correlationId()).isEqualTo(generatedCorrelationId);
    }

    @Test
    void submitWithBlankCorrelationHeaderGeneratesAndReusesCorrelationId() {
        String idempotencyKey = "idem-blank-correlation-" + UUID.randomUUID();

        ResponseEntity<TaskView> response = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                idempotencyKey), "   ");
        String generatedCorrelationId = response.getHeaders().getFirst("X-Correlation-Id");

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(generatedCorrelationId).isNotBlank();
        assertThat(generatedCorrelationId).isNotEqualTo("   ");
        assertThat(response.getBody().correlationId()).isEqualTo(generatedCorrelationId);

        List<TaskEventMessage> events = consumeEvents(generatedCorrelationId, 1, Duration.ofSeconds(10));
        assertThat(events).hasSize(1);
        assertThat(events.get(0).correlationId()).isEqualTo(generatedCorrelationId);
    }

    @Test
    void idempotentReplayReturnsExistingTaskWithoutDuplicatePublishes() {
        String idempotencyKey = "idem-replay-" + UUID.randomUUID();
        String correlationId = "corr-replay-" + UUID.randomUUID();

        ResponseEntity<TaskView> firstResponse = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                idempotencyKey), correlationId);

        ResponseEntity<TaskView> replayResponse = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                idempotencyKey), "corr-replay-second");

        assertThat(firstResponse.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replayResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replayResponse.getBody()).isNotNull();
        assertThat(replayResponse.getBody().id()).isEqualTo(firstResponse.getBody().id());
        assertThat(replayResponse.getBody().correlationId()).isEqualTo(correlationId);
        assertThat(replayResponse.getBody().scheduledTime()).isNull();
        assertThat(countTasksForIdempotencyKey(idempotencyKey)).isEqualTo(1);
        assertThat(consumeEvents(correlationId, 2, Duration.ofSeconds(10))).hasSize(1);
        assertThat(consumeReadyMessages(correlationId, 2, Duration.ofSeconds(10))).hasSize(1);
    }

    @Test
    void idempotentReplayForScheduledTaskMatchesAtPostgresMicrosecondPrecision() {
        String idempotencyKey = "idem-replay-scheduled-" + UUID.randomUUID();
        String correlationId = "corr-replay-scheduled-" + UUID.randomUUID();
        Instant scheduledTime = Instant.now().plus(Duration.ofHours(2)).truncatedTo(ChronoUnit.SECONDS).plusNanos(123_456_789L);
        Instant persistedScheduledTime = scheduledTime.truncatedTo(ChronoUnit.SECONDS).plusNanos(123_457_000L);

        ResponseEntity<TaskView> firstResponse = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                scheduledTime,
                idempotencyKey), correlationId);

        ResponseEntity<TaskView> replayResponse = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                scheduledTime,
                idempotencyKey), "corr-replay-scheduled-second");

        assertThat(firstResponse.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(replayResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(firstResponse.getBody()).isNotNull();
        assertThat(replayResponse.getBody()).isNotNull();
        assertThat(replayResponse.getBody().id()).isEqualTo(firstResponse.getBody().id());
        assertThat(firstResponse.getBody().scheduledTime()).isEqualTo(persistedScheduledTime);
        assertThat(replayResponse.getBody().scheduledTime()).isEqualTo(persistedScheduledTime);
        assertThat(replayResponse.getBody().correlationId()).isEqualTo(correlationId);
        assertThat(countTasksForIdempotencyKey(idempotencyKey)).isEqualTo(1);
        assertThat(consumeEvents(correlationId, 2, Duration.ofSeconds(10))).hasSize(1);
        assertThat(consumeReadyMessages(correlationId, 1, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void explicitScheduledTimeConflictsWithExistingImmediateReplay() {
        String idempotencyKey = "idem-null-vs-explicit-" + UUID.randomUUID();
        String correlationId = "corr-null-vs-explicit-" + UUID.randomUUID();

        ResponseEntity<TaskView> createdResponse = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                idempotencyKey), correlationId);

        ResponseEntity<ApiErrorResponse> conflictResponse = restTemplate.exchange(
                "/tasks",
                HttpMethod.POST,
                requestEntity(new SubmitTaskRequest(
                        "sleep",
                        TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                        createdResponse.getBody().createdAt(),
                        idempotencyKey), "corr-null-vs-explicit-second"),
                ApiErrorResponse.class);

        ResponseEntity<TaskView> fetchedTask = restTemplate.getForEntity("/tasks/{id}", TaskView.class, createdResponse.getBody().id());

        assertThat(conflictResponse.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(fetchedTask.getBody()).isNotNull();
        assertThat(fetchedTask.getBody().scheduledTime()).isNull();
        assertThat(fetchedTask.getBody().correlationId()).isEqualTo(correlationId);
    }

    @Test
    void idempotencyMismatchReturnsConflictAndPreservesOriginalCorrelationId() {
        String idempotencyKey = "idem-mismatch-" + UUID.randomUUID();
        String correlationId = "corr-mismatch-" + UUID.randomUUID();

        ResponseEntity<TaskView> createdResponse = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                idempotencyKey), correlationId);

        ResponseEntity<ApiErrorResponse> conflictResponse = restTemplate.exchange(
                "/tasks",
                HttpMethod.POST,
                requestEntity(new SubmitTaskRequest(
                        "sleep",
                        TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 1000),
                        null,
                        idempotencyKey), "corr-mismatch-second"),
                ApiErrorResponse.class);

        ResponseEntity<TaskView> fetchedTask = restTemplate.getForEntity("/tasks/{id}", TaskView.class, createdResponse.getBody().id());

        assertThat(conflictResponse.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(fetchedTask.getBody()).isNotNull();
        assertThat(fetchedTask.getBody().correlationId()).isEqualTo(correlationId);
    }

    @Test
    void getTaskReturnsPersistedTaskView() {
        ResponseEntity<TaskView> createdResponse = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                null,
                "idem-query-" + UUID.randomUUID()), "corr-query-" + UUID.randomUUID());

        ResponseEntity<TaskView> getResponse = restTemplate.getForEntity("/tasks/{id}", TaskView.class, createdResponse.getBody().id());

        assertThat(getResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getResponse.getBody()).isNotNull();
        assertThat(getResponse.getBody().id()).isEqualTo(createdResponse.getBody().id());
        assertThat(getResponse.getBody().correlationId()).isEqualTo(createdResponse.getBody().correlationId());
        assertThat(getResponse.getBody().scheduledTime()).isNull();
    }

    @Test
    void getTaskReturnsNotFoundForUnknownTask() {
        ResponseEntity<ApiErrorResponse> response = restTemplate.getForEntity("/tasks/{id}", ApiErrorResponse.class, 999_999L);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().code()).isEqualTo("TASK_NOT_FOUND");
    }

    @Test
    void cancelTaskReturnsNotFoundForUnknownTask() {
        ResponseEntity<ApiErrorResponse> response = cancelTaskForError(999_999L);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().code()).isEqualTo("TASK_NOT_FOUND");
    }

    @Test
    void cancelQueuedTaskTransitionsToCancelledAndPublishesEventWithoutDlq() {
        String correlationId = "corr-cancel-queued-" + UUID.randomUUID();
        long taskId = insertTask(
                TaskStatus.QUEUED,
                correlationId,
                null,
                Instant.now().plus(Duration.ofHours(1)),
                null,
                null,
                null,
                null,
                null,
                null,
                null);

        ResponseEntity<TaskView> response = cancelTask(taskId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(response.getBody().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(response.getBody().finishedAt()).isNotNull();
        assertThat(response.getBody().correlationId()).isEqualTo(correlationId);

        List<TaskEventMessage> events = consumeEvents(correlationId, 1, Duration.ofSeconds(10));
        assertThat(events).hasSize(1);
        assertThat(events.get(0).eventType()).isEqualTo(EventType.TASK_CANCELLED);
        assertThat(consumeDlqMessages(correlationId, 1, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void cancelActiveRunningTaskReturnsConflictWithoutEvent() {
        String correlationId = "corr-cancel-active-" + UUID.randomUUID();
        long taskId = insertTask(
                TaskStatus.RUNNING,
                correlationId,
                null,
                Instant.now().plus(Duration.ofHours(1)),
                null,
                "worker-1",
                Instant.now().plus(Duration.ofMinutes(5)),
                Instant.now(),
                null,
                null,
                Instant.now());

        ResponseEntity<ApiErrorResponse> response = cancelTaskForError(taskId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().code()).isEqualTo("TASK_CONFLICT");
        assertThat(consumeEvents(correlationId, 1, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void cancelStaleRunningTaskPreservesAuditFieldsAndPublishesEventWithoutDlq() {
        String correlationId = "corr-cancel-stale-running-" + UUID.randomUUID();
        Instant dispatchedAt = Instant.parse("2026-03-26T10:15:30Z");
        long taskId = insertTask(
                TaskStatus.RUNNING,
                correlationId,
                null,
                Instant.now().plus(Duration.ofHours(1)),
                dispatchedAt,
                "worker-1",
                Instant.now().minus(Duration.ofMinutes(5)),
                Instant.now().minus(Duration.ofMinutes(6)),
                "previous failure",
                "{\"success\":true}",
                Instant.parse("2026-03-26T10:10:30Z"));

        ResponseEntity<TaskView> response = cancelTask(taskId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(response.getBody().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(response.getBody().dispatchedAt()).isEqualTo(dispatchedAt);
        assertThat(response.getBody().lastError()).isEqualTo("previous failure");
        assertThat(response.getBody().result()).isEqualTo(TaskJsonSupport.newObjectMapper().createObjectNode().put("success", true));

        List<TaskEventMessage> events = consumeEvents(correlationId, 1, Duration.ofSeconds(10));
        assertThat(events).hasSize(1);
        assertThat(events.get(0).eventType()).isEqualTo(EventType.TASK_CANCELLED);
        assertThat(consumeDlqMessages(correlationId, 1, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void repeatedCancelIsIdempotentAndPublishesOnlyOneEvent() {
        String correlationId = "corr-cancel-repeat-" + UUID.randomUUID();
        long taskId = insertTask(
                TaskStatus.QUEUED,
                correlationId,
                null,
                Instant.now().plus(Duration.ofHours(1)),
                null,
                null,
                null,
                null,
                null,
                null,
                null);

        ResponseEntity<TaskView> firstResponse = cancelTask(taskId);
        ResponseEntity<TaskView> secondResponse = cancelTask(taskId);

        assertThat(firstResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(secondResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(secondResponse.getBody()).isNotNull();
        assertThat(secondResponse.getBody().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(secondResponse.getBody().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(secondResponse.getBody().finishedAt()).isEqualTo(firstResponse.getBody().finishedAt());
        assertThat(secondResponse.getBody().updatedAt()).isEqualTo(firstResponse.getBody().updatedAt());

        List<TaskEventMessage> events = consumeEvents(correlationId, 2, Duration.ofSeconds(10));
        assertThat(events).hasSize(1);
        assertThat(events.get(0).eventType()).isEqualTo(EventType.TASK_CANCELLED);
    }

    @Test
    void cancelTerminalNonCancelledTaskReturnsExistingRepresentationWithoutMutationOrEvent() {
        String correlationId = "corr-cancel-succeeded-" + UUID.randomUUID();
        Instant finishedAt = Instant.parse("2026-03-26T10:20:30Z");
        long taskId = insertTask(
                TaskStatus.SUCCEEDED,
                correlationId,
                null,
                Instant.now().plus(Duration.ofHours(1)),
                null,
                null,
                null,
                null,
                null,
                "{\"success\":true}",
                finishedAt);

        ResponseEntity<TaskView> response = cancelTask(taskId);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(response.getBody().deadReason()).isNull();
        assertThat(response.getBody().result()).isEqualTo(TaskJsonSupport.newObjectMapper().createObjectNode().put("success", true));
        assertThat(response.getBody().finishedAt()).isEqualTo(finishedAt);
        assertThat(consumeEvents(correlationId, 1, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void phaseThreeSmokePathSupportsSubmitGetCancelAndFollowUpGet() {
        String idempotencyKey = "idem-phase3-smoke-" + UUID.randomUUID();
        String correlationId = "corr-phase3-smoke-" + UUID.randomUUID();
        Instant scheduledTime = Instant.now().plus(Duration.ofHours(2)).truncatedTo(ChronoUnit.MICROS);

        ResponseEntity<TaskView> createResponse = submitTask(new SubmitTaskRequest(
                "sleep",
                TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                scheduledTime,
                idempotencyKey), correlationId);
        ResponseEntity<TaskView> getBeforeCancel = restTemplate.getForEntity("/tasks/{id}", TaskView.class, createResponse.getBody().id());
        ResponseEntity<TaskView> cancelResponse = cancelTask(createResponse.getBody().id());
        ResponseEntity<TaskView> getAfterCancel = restTemplate.getForEntity("/tasks/{id}", TaskView.class, createResponse.getBody().id());

        assertThat(createResponse.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(getBeforeCancel.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getBeforeCancel.getBody()).isNotNull();
        assertThat(getBeforeCancel.getBody().status()).isEqualTo(TaskStatus.QUEUED);
        assertThat(cancelResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(cancelResponse.getBody()).isNotNull();
        assertThat(cancelResponse.getBody().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(cancelResponse.getBody().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(getAfterCancel.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getAfterCancel.getBody()).isNotNull();
        assertThat(getAfterCancel.getBody().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(getAfterCancel.getBody().deadReason()).isEqualTo(DeadReason.CANCELLED);

        List<TaskEventMessage> events = consumeEvents(correlationId, 2, Duration.ofSeconds(10));
        assertThat(events).hasSize(2);
        assertThat(events.stream().map(TaskEventMessage::eventType).collect(Collectors.toSet()))
                .containsExactlyInAnyOrder(EventType.TASK_SUBMITTED, EventType.TASK_CANCELLED);
        assertThat(consumeReadyMessages(correlationId, 1, Duration.ofSeconds(2))).isEmpty();
        assertThat(consumeDlqMessages(correlationId, 1, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void concurrentSameKeySubmitProducesSingleTaskRow() throws Exception {
        String idempotencyKey = "idem-concurrent-" + UUID.randomUUID();
        var executor = Executors.newFixedThreadPool(2);
        try {
            Callable<ResponseEntity<TaskView>> taskOne = () -> submitTask(new SubmitTaskRequest(
                    "sleep",
                    TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                    null,
                    idempotencyKey), "corr-concurrent-a");
            Callable<ResponseEntity<TaskView>> taskTwo = () -> submitTask(new SubmitTaskRequest(
                    "sleep",
                    TaskJsonSupport.newObjectMapper().createObjectNode().put("durationMs", 5000),
                    null,
                    idempotencyKey), "corr-concurrent-b");

            Future<ResponseEntity<TaskView>> first = executor.submit(taskOne);
            Future<ResponseEntity<TaskView>> second = executor.submit(taskTwo);

            ResponseEntity<TaskView> firstResponse = first.get(15, TimeUnit.SECONDS);
            ResponseEntity<TaskView> secondResponse = second.get(15, TimeUnit.SECONDS);
            var statuses = List.of(firstResponse.getStatusCode(), secondResponse.getStatusCode());
            List<TaskView> tasks = List.of(firstResponse.getBody(), secondResponse.getBody());

            assertThat(statuses).containsExactlyInAnyOrder(HttpStatus.CREATED, HttpStatus.OK);
            assertThat(tasks.stream().map(TaskView::id).distinct().count()).isEqualTo(1);
            assertThat(tasks.stream().map(TaskView::correlationId).distinct().count()).isEqualTo(1);
            assertThat(tasks.get(0).correlationId()).isIn("corr-concurrent-a", "corr-concurrent-b");
            assertThat(countTasksForIdempotencyKey(idempotencyKey)).isEqualTo(1);
        } finally {
            executor.shutdownNow();
        }
    }

    private ResponseEntity<TaskView> submitTask(SubmitTaskRequest request, String correlationId) {
        return restTemplate.exchange("/tasks", HttpMethod.POST, requestEntity(request, correlationId), TaskView.class);
    }

    private ResponseEntity<TaskView> cancelTask(long taskId) {
        return restTemplate.exchange("/tasks/{id}", HttpMethod.DELETE, HttpEntity.EMPTY, TaskView.class, taskId);
    }

    private ResponseEntity<ApiErrorResponse> cancelTaskForError(long taskId) {
        return restTemplate.exchange("/tasks/{id}", HttpMethod.DELETE, HttpEntity.EMPTY, ApiErrorResponse.class, taskId);
    }

    private HttpEntity<SubmitTaskRequest> requestEntity(SubmitTaskRequest request, String correlationId) {
        HttpHeaders headers = new HttpHeaders();
        if (correlationId != null) {
            headers.add("X-Correlation-Id", correlationId);
        }
        return new HttpEntity<>(request, headers);
    }

    private int countTasksForIdempotencyKey(String idempotencyKey) {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM tasks WHERE idempotency_key = ?", Integer.class, idempotencyKey);
        return count == null ? 0 : count;
    }

    private List<TaskEventMessage> consumeEvents(String correlationId, int expectedCount, Duration timeout) {
        return consumeMessages(
                TopicNames.EVENTS,
                TaskEventMessage.class,
                timeout,
                message -> correlationId.equals(message.correlationId()),
                expectedCount);
    }

    private List<ReadyTaskMessage> consumeReadyMessages(String correlationId, int expectedCount, Duration timeout) {
        return consumeMessages(
                TopicNames.READY,
                ReadyTaskMessage.class,
                timeout,
                message -> correlationId.equals(message.correlationId()),
                expectedCount);
    }

    private List<TaskDlqMessage> consumeDlqMessages(String correlationId, int expectedCount, Duration timeout) {
        return consumeMessages(
                TopicNames.DLQ,
                TaskDlqMessage.class,
                timeout,
                message -> correlationId.equals(message.correlationId()),
                expectedCount);
    }

    private long insertTask(
            TaskStatus status,
            String correlationId,
            DeadReason deadReason,
            Instant scheduledTime,
            Instant dispatchedAt,
            String leaseOwner,
            Instant leaseExpiresAt,
            Instant heartbeatAt,
            String lastError,
            String resultJson,
            Instant terminalTime) {
        return Objects.requireNonNull(jdbcTemplate.queryForObject(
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
                    dispatched_at,
                    lease_owner,
                    lease_expires_at,
                    heartbeat_at,
                    last_error,
                    dead_reason,
                    idempotency_key,
                    correlation_id,
                    started_at,
                    finished_at
                ) VALUES (
                    ?,
                    ?,
                    CAST(? AS jsonb),
                    CAST(? AS jsonb),
                    ?,
                    ?,
                    ?,
                    ?,
                    ?,
                    ?,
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
                "sleep",
                "{\"durationMs\":5000}",
                resultJson,
                0,
                5,
                null,
                timestamp(scheduledTime),
                timestamp(dispatchedAt),
                leaseOwner,
                timestamp(leaseExpiresAt),
                timestamp(heartbeatAt),
                lastError,
                deadReason == null ? null : deadReason.name(),
                "seeded-" + UUID.randomUUID(),
                correlationId,
                timestamp(status == TaskStatus.RUNNING ? terminalTime : null),
                timestamp(status == TaskStatus.SUCCEEDED || status == TaskStatus.DEAD ? terminalTime : null)));
    }

    private Timestamp timestamp(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private <T> List<T> consumeMessages(
            String topic,
            Class<T> messageType,
            Duration timeout,
            java.util.function.Predicate<T> predicate,
            int expectedCount) {
        Map<String, Object> configuration = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, topic + "-it-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, KafkaConventions.AUTO_OFFSET_RESET_EARLIEST);

        try (Consumer<String, T> consumer = new KafkaConsumer<>(configuration, new StringDeserializer(), TaskJsonSupport.newDeserializer(messageType))) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + timeout.toNanos();
            List<T> matches = new ArrayList<>();
            while (System.nanoTime() < deadline && matches.size() < expectedCount) {
                ConsumerRecords<String, T> records = consumer.poll(Duration.ofMillis(250));
                records.forEach(record -> {
                    if (predicate.test(record.value())) {
                        matches.add(record.value());
                    }
                });
            }
            return matches;
        }
    }

    private static void createTopics() throws Exception {
        Map<String, Object> configuration = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        try (AdminClient adminClient = AdminClient.create(configuration)) {
            List<NewTopic> topics = List.of(
                    new NewTopic(TopicNames.READY, 1, (short) 1),
                    new NewTopic(TopicNames.EVENTS, 1, (short) 1),
                    new NewTopic(TopicNames.DLQ, 1, (short) 1));
            try {
                adminClient.createTopics(topics).all().get(15, TimeUnit.SECONDS);
            } catch (java.util.concurrent.ExecutionException exception) {
                if (!(exception.getCause() instanceof TopicExistsException)) {
                    throw exception;
                }
            }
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
