package dev.ammarsalman.tasks.worker.integration;

import static dev.ammarsalman.tasks.testsupport.kafka.TaskKafkaIntegrationTestSupport.createTaskTopics;
import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.testsupport.db.PostgresIntegrationTestSupport;
import dev.ammarsalman.tasks.testsupport.kafka.TaskKafkaIntegrationTestSupport;
import dev.ammarsalman.tasks.worker.smoke.ReadyTaskSmokeTracker;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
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
class ReadyTaskManualCommitIntegrationTest {

    private static final String WORKER_GROUP_ID = "worker-smoke-it";
    private static final String EXECUTION_MODE = "HYBRID_LEASED";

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

    @Autowired
    private ReadyTaskSmokeTracker readyTaskSmokeTracker;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        PostgresIntegrationTestSupport.registerDatasourceAndDbEnv(registry, POSTGRESQL_CONTAINER);
        registry.add("spring.flyway.enabled", () -> false);
        registry.add("MODE", () -> EXECUTION_MODE);
        registry.add("LEASE_DURATION_SECONDS", () -> "30");
        registry.add("LEASE_RENEW_SECONDS", () -> "10");
        registry.add("MAX_RETRIES_DEFAULT", () -> "5");
        TaskKafkaIntegrationTestSupport.registerKafkaBrokerAndTopicEnv(registry, KAFKA_CONTAINER::getBootstrapServers, 3, (short) 1);
        registry.add("KAFKA_WORKER_GROUP_ID", () -> WORKER_GROUP_ID);
        registry.add("KAFKA_MAX_POLL_RECORDS", () -> "10");
        registry.add("KAFKA_MAX_POLL_INTERVAL_MS", () -> "300000");
        registry.add("KAFKA_AUTO_OFFSET_RESET", () -> KafkaConventions.AUTO_OFFSET_RESET_EARLIEST);
        registry.add("WORKER_MAX_HANDLER_RUNTIME_MS", () -> "240000");
        registry.add("RETRY_BACKOFF_BASE_MS", () -> "1000");
        registry.add("RETRY_BACKOFF_MULTIPLIER", () -> "2.0");
        registry.add("RETRY_BACKOFF_MAX_MS", () -> "60000");
        registry.add("RETRY_BACKOFF_JITTER_ENABLED", () -> "false");
        registry.add("tasks.worker.smoke.enabled", () -> "true");
    }

    @BeforeAll
    void setUpInfrastructure() throws Exception {
        PostgresIntegrationTestSupport.migrateSchema(POSTGRESQL_CONTAINER);
    }

    @Test
    void acknowledgesTerminalReadyMessageAndCommitsOffsetManually() throws Exception {
        long taskId = 701L;
        jdbcTemplate.update(
                "INSERT INTO tasks (id, status, task_type, scheduled_time, created_at, updated_at, finished_at) VALUES (?, ?, ?, NOW(), NOW(), NOW(), NOW())",
                taskId,
                TaskStatus.SUCCEEDED.name(),
                "sleep");

        RecordMetadata recordMetadata = publishReadyMessage(new ReadyTaskMessage(
                taskId,
                "sleep",
                "corr-smoke",
                Instant.now()));

        assertThat(readyTaskSmokeTracker.awaitAcknowledgedTask(taskId, Duration.ofSeconds(15))).isTrue();
        assertThat(readyTaskSmokeTracker.checkedTaskStatus(taskId)).hasValue(TaskStatus.SUCCEEDED);

        TopicPartition topicPartition = new TopicPartition(TopicNames.READY, recordMetadata.partition());
        long expectedCommittedOffset = recordMetadata.offset() + 1;
        assertThat(waitForCommittedOffset(topicPartition, expectedCommittedOffset, Duration.ofSeconds(15))).isTrue();
    }

    @Test
    void doesNotAcknowledgeRunnableReadyMessage() throws Exception {
        long taskId = 702L;
        jdbcTemplate.update(
                "INSERT INTO tasks (id, status, task_type, scheduled_time, created_at, updated_at) VALUES (?, ?, ?, NOW(), NOW(), NOW())",
                taskId,
                TaskStatus.QUEUED.name(),
                "sleep");

        RecordMetadata recordMetadata = publishReadyMessage(new ReadyTaskMessage(
                taskId,
                "sleep",
                "corr-runnable",
                Instant.now()));

        assertThat(readyTaskSmokeTracker.awaitAcknowledgedTask(taskId, Duration.ofSeconds(3))).isFalse();
        assertThat(readyTaskSmokeTracker.checkedTaskStatus(taskId)).hasValue(TaskStatus.QUEUED);

        TopicPartition topicPartition = new TopicPartition(TopicNames.READY, recordMetadata.partition());
        long expectedCommittedOffset = recordMetadata.offset() + 1;
        assertThat(waitForCommittedOffset(topicPartition, expectedCommittedOffset, Duration.ofSeconds(3))).isFalse();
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

    private boolean waitForCommittedOffset(TopicPartition topicPartition, long expectedOffset, Duration timeout) throws Exception {
        Map<String, Object> configuration = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_CONTAINER.getBootstrapServers());
        try (AdminClient adminClient = AdminClient.create(configuration)) {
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
}
