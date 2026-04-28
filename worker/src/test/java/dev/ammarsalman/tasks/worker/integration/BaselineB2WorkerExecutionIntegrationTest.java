package dev.ammarsalman.tasks.worker.integration;

import static dev.ammarsalman.tasks.testsupport.kafka.TaskKafkaIntegrationTestSupport.createTaskTopics;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport;
import dev.ammarsalman.tasks.testsupport.kafka.TaskKafkaIntegrationTestSupport;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class BaselineB2WorkerExecutionIntegrationTest {

    private static final String WORKER_GROUP_ID = "worker-b2-execution-it";

    static final PostgreSQLContainer<?> POSTGRESQL_CONTAINER = new PostgreSQLContainer<>("postgres:16-alpine");

    static final KafkaContainer KAFKA_CONTAINER = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));

    static {
        Startables.deepStart(POSTGRESQL_CONTAINER, KAFKA_CONTAINER).join();
        try {
            createTaskTopics(KAFKA_CONTAINER.getBootstrapServers(), 3, (short) 1);
        } catch (Exception exception) {
            throw new ExceptionInInitializerError(exception);
        }
    }

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        PostgresIntegrationTestSupport.registerDatasourceAndDbEnv(registry, POSTGRESQL_CONTAINER);
        registry.add("spring.flyway.enabled", () -> false);
        registry.add("MODE", () -> "KAFKA_ONLY_B2");
        registry.add("MAX_RETRIES_DEFAULT", () -> "5");
        TaskKafkaIntegrationTestSupport.registerKafkaBrokerAndTopicEnv(registry, KAFKA_CONTAINER::getBootstrapServers, 3, (short) 1);
        registry.add("KAFKA_WORKER_GROUP_ID", () -> WORKER_GROUP_ID);
        registry.add("KAFKA_MAX_POLL_RECORDS", () -> "1");
        registry.add("KAFKA_MAX_POLL_INTERVAL_MS", () -> "300000");
        registry.add("KAFKA_AUTO_OFFSET_RESET", () -> KafkaConventions.AUTO_OFFSET_RESET_EARLIEST);
        registry.add("WORKER_MAX_HANDLER_RUNTIME_MS", () -> "240000");
        registry.add("RETRY_BACKOFF_BASE_MS", () -> "1000");
        registry.add("RETRY_BACKOFF_MULTIPLIER", () -> "2.0");
        registry.add("RETRY_BACKOFF_MAX_MS", () -> "60000");
        registry.add("RETRY_BACKOFF_JITTER_ENABLED", () -> "false");
    }

    @BeforeAll
    void setUpInfrastructure() {
        PostgresIntegrationTestSupport.migrateSchema(POSTGRESQL_CONTAINER);
    }

    @Test
    void executesReadyTaskInB2WithoutLeaseAndCommitsOffsetAfterSuccessFinalise() throws Exception {
        String correlationId = "corr-worker-b2-success-" + UUID.randomUUID();
        long taskId = insertTask(TaskStatus.QUEUED, correlationId, "sleep", "{\"durationMs\":50}", 0, 5);

        RecordMetadata recordMetadata = publishReadyMessage(new ReadyTaskMessage(taskId, "sleep", correlationId, Instant.now()));

        assertThat(waitForTaskStatus(taskId, TaskStatus.SUCCEEDED, Duration.ofSeconds(15))).isTrue();

        Map<String, Object> persisted = jdbcTemplate.queryForMap(
                "SELECT status, attempts, lease_owner, lease_expires_at, heartbeat_at, finished_at, result::text AS result_text FROM tasks WHERE id = ?",
                taskId);
        assertThat(persisted.get("status")).isEqualTo("SUCCEEDED");
        assertThat(((Number) persisted.get("attempts")).intValue()).isEqualTo(1);
        assertThat(persisted.get("lease_owner")).isNull();
        assertThat(persisted.get("lease_expires_at")).isNull();
        assertThat(persisted.get("heartbeat_at")).isNull();
        assertThat(persisted.get("finished_at")).isNotNull();
        assertThat(jsonNode((String) persisted.get("result_text"))).isEqualTo(jsonNode("{\"sleptMs\":50}"));

        List<TaskEventMessage> events = consumeMessages(
                TopicNames.EVENTS,
                TaskEventMessage.class,
                Duration.ofSeconds(10),
                message -> correlationId.equals(message.correlationId()),
                2);
        assertThat(events).extracting(TaskEventMessage::eventType)
                .containsExactlyInAnyOrder(EventType.TASK_RUNNING, EventType.TASK_SUCCEEDED);

        TopicPartition topicPartition = new TopicPartition(TopicNames.READY, recordMetadata.partition());
        assertThat(waitForCommittedOffset(topicPartition, recordMetadata.offset() + 1, Duration.ofSeconds(15))).isTrue();
    }

    @Test
    void executesRedeliveredRunningTaskInB2WithoutLeaseRecovery() throws Exception {
        String correlationId = "corr-worker-b2-running-redelivery-" + UUID.randomUUID();
        long taskId = insertB2RunningTask(correlationId);

        RecordMetadata recordMetadata = publishReadyMessage(new ReadyTaskMessage(taskId, "sleep", correlationId, Instant.now()));

        assertThat(waitForTaskStatus(taskId, TaskStatus.SUCCEEDED, Duration.ofSeconds(15))).isTrue();

        Map<String, Object> persisted = jdbcTemplate.queryForMap(
                "SELECT status, attempts, lease_owner, lease_expires_at, heartbeat_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(persisted.get("status")).isEqualTo("SUCCEEDED");
        assertThat(((Number) persisted.get("attempts")).intValue()).isEqualTo(1);
        assertThat(persisted.get("lease_owner")).isNull();
        assertThat(persisted.get("lease_expires_at")).isNull();
        assertThat(persisted.get("heartbeat_at")).isNull();

        TopicPartition topicPartition = new TopicPartition(TopicNames.READY, recordMetadata.partition());
        assertThat(waitForCommittedOffset(topicPartition, recordMetadata.offset() + 1, Duration.ofSeconds(15))).isTrue();
    }

    @Test
    void transitionsRetryablePoisonFailureToRetryingInB2AndCommitsOffset() throws Exception {
        String correlationId = "corr-worker-b2-retrying-" + UUID.randomUUID();
        Instant beforePublish = Instant.now();
        long taskId = insertTask(TaskStatus.QUEUED, correlationId, "poison_fail", "{}", 0, 5);

        RecordMetadata recordMetadata = publishReadyMessage(new ReadyTaskMessage(taskId, "poison_fail", correlationId, Instant.now()));

        assertThat(waitForTaskStatus(taskId, TaskStatus.RETRYING, Duration.ofSeconds(15))).isTrue();

        Map<String, Object> persisted = jdbcTemplate.queryForMap(
                "SELECT status, attempts, last_error, dead_reason, scheduled_time, lease_owner, lease_expires_at, heartbeat_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(persisted.get("status")).isEqualTo("RETRYING");
        assertThat(((Number) persisted.get("attempts")).intValue()).isEqualTo(1);
        assertThat((String) persisted.get("last_error")).contains("poison_fail always fails");
        assertThat(persisted.get("dead_reason")).isNull();
        assertThat(persisted.get("lease_owner")).isNull();
        assertThat(persisted.get("lease_expires_at")).isNull();
        assertThat(persisted.get("heartbeat_at")).isNull();
        Instant scheduledTime = ((Timestamp) persisted.get("scheduled_time")).toInstant();
        assertThat(scheduledTime).isAfter(beforePublish.plusMillis(500));
        assertThat(scheduledTime).isBefore(beforePublish.plusSeconds(5));

        List<TaskEventMessage> events = consumeMessages(
                TopicNames.EVENTS,
                TaskEventMessage.class,
                Duration.ofSeconds(10),
                message -> correlationId.equals(message.correlationId()),
                3);
        assertThat(events).extracting(TaskEventMessage::eventType)
                .containsExactly(EventType.TASK_RUNNING, EventType.TASK_FAILED, EventType.TASK_RETRYING);

        TopicPartition topicPartition = new TopicPartition(TopicNames.READY, recordMetadata.partition());
        assertThat(waitForCommittedOffset(topicPartition, recordMetadata.offset() + 1, Duration.ofSeconds(15))).isTrue();
    }

    @Test
    void transitionsExhaustedPoisonFailureToDeadInB2PublishesDlqAndCommitsOffset() throws Exception {
        String correlationId = "corr-worker-b2-dead-" + UUID.randomUUID();
        long taskId = insertTask(TaskStatus.QUEUED, correlationId, "poison_fail", "{}", 4, 5);

        RecordMetadata recordMetadata = publishReadyMessage(new ReadyTaskMessage(taskId, "poison_fail", correlationId, Instant.now()));

        assertThat(waitForTaskStatus(taskId, TaskStatus.DEAD, Duration.ofSeconds(15))).isTrue();

        Map<String, Object> persisted = jdbcTemplate.queryForMap(
                "SELECT status, attempts, dead_reason, last_error, finished_at, lease_owner, lease_expires_at, heartbeat_at FROM tasks WHERE id = ?",
                taskId);
        assertThat(persisted.get("status")).isEqualTo("DEAD");
        assertThat(((Number) persisted.get("attempts")).intValue()).isEqualTo(5);
        assertThat(persisted.get("dead_reason")).isEqualTo(DeadReason.MAX_RETRIES_EXCEEDED.name());
        assertThat((String) persisted.get("last_error")).contains("poison_fail always fails");
        assertThat(persisted.get("finished_at")).isNotNull();
        assertThat(persisted.get("lease_owner")).isNull();
        assertThat(persisted.get("lease_expires_at")).isNull();
        assertThat(persisted.get("heartbeat_at")).isNull();

        List<TaskDlqMessage> dlqMessages = consumeMessages(
                TopicNames.DLQ,
                TaskDlqMessage.class,
                Duration.ofSeconds(10),
                message -> correlationId.equals(message.correlationId()),
                1);
        assertThat(dlqMessages).singleElement().satisfies(message -> {
            assertThat(message.taskId()).isEqualTo(taskId);
            assertThat(message.deadReason()).isEqualTo(DeadReason.MAX_RETRIES_EXCEEDED);
            assertThat(message.lastError()).contains("poison_fail always fails");
        });

        List<TaskEventMessage> events = consumeMessages(
                TopicNames.EVENTS,
                TaskEventMessage.class,
                Duration.ofSeconds(10),
                message -> correlationId.equals(message.correlationId()),
                3);
        assertThat(events).extracting(TaskEventMessage::eventType)
                .containsExactly(EventType.TASK_RUNNING, EventType.TASK_FAILED, EventType.TASK_DEAD);

        TopicPartition topicPartition = new TopicPartition(TopicNames.READY, recordMetadata.partition());
        assertThat(waitForCommittedOffset(topicPartition, recordMetadata.offset() + 1, Duration.ofSeconds(15))).isTrue();
    }

    private long insertTask(TaskStatus status, String correlationId, String taskType, String payloadJson, int attempts, int maxRetries) {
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
                    ?,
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
                status.name(),
                taskType,
                payloadJson,
                attempts,
                maxRetries,
                correlationId,
                correlationId + "-idem");
    }

    private long insertB2RunningTask(String correlationId) {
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
                    started_at,
                    created_at,
                    updated_at
                ) VALUES (
                    'RUNNING',
                    'sleep',
                    CAST(? AS jsonb),
                    1,
                    5,
                    NOW() - INTERVAL '1 second',
                    ?,
                    ?,
                    NOW(),
                    NOW(),
                    NOW()
                )
                RETURNING id
                """,
                Long.class,
                "{\"durationMs\":50}",
                correlationId,
                correlationId + "-idem");
    }

    private RecordMetadata publishReadyMessage(ReadyTaskMessage message) throws ExecutionException, InterruptedException {
        Map<String, Object> configuration = new HashMap<>();
        configuration.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_CONTAINER.getBootstrapServers());

        DefaultKafkaProducerFactory<String, ReadyTaskMessage> producerFactory =
                new DefaultKafkaProducerFactory<>(configuration, new StringSerializer(), TaskJsonSupport.newSerializer());
        KafkaTemplate<String, ReadyTaskMessage> kafkaTemplate = new KafkaTemplate<>(producerFactory);
        try {
            return kafkaTemplate.send(TopicNames.READY, Long.toString(message.taskId()), message)
                    .get(10, TimeUnit.SECONDS)
                    .getRecordMetadata();
        } catch (java.util.concurrent.TimeoutException exception) {
            throw new IllegalStateException("Timed out publishing ready task message", exception);
        } finally {
            producerFactory.destroy();
        }
    }

    private boolean waitForTaskStatus(long taskId, TaskStatus expectedStatus, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            String status = jdbcTemplate.queryForObject("SELECT status FROM tasks WHERE id = ?", String.class, taskId);
            if (expectedStatus.name().equals(status)) {
                return true;
            }
            Thread.sleep(250L);
        }
        return false;
    }

    private boolean waitForCommittedOffset(TopicPartition topicPartition, long expectedOffset, Duration timeout) throws Exception {
        try (AdminClient adminClient = adminClient()) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                Map<TopicPartition, OffsetAndMetadata> offsets = adminClient.listConsumerGroupOffsets(WORKER_GROUP_ID)
                        .partitionsToOffsetAndMetadata()
                        .get(5, TimeUnit.SECONDS);
                OffsetAndMetadata offset = offsets.get(topicPartition);
                if (offset != null && offset.offset() == expectedOffset) {
                    return true;
                }
                Thread.sleep(250L);
            }
        }
        return false;
    }

    private AdminClient adminClient() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_CONTAINER.getBootstrapServers()));
    }

    private <T> List<T> consumeMessages(String topic, Class<T> messageType, Duration timeout, Predicate<T> predicate, int expectedCount) {
        Map<String, Object> configuration = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_CONTAINER.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, topic + "-worker-b2-it-" + UUID.randomUUID(),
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

    private JsonNode jsonNode(String value) {
        try {
            return TaskJsonSupport.newObjectMapper().readTree(value);
        } catch (Exception exception) {
            throw new IllegalArgumentException("Invalid test JSON", exception);
        }
    }
}
