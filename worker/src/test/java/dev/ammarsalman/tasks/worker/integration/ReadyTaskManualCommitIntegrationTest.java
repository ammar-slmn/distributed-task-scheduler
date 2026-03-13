package dev.ammarsalman.tasks.worker.integration;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.worker.smoke.ReadyTaskSmokeTracker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.flywaydb.core.Flyway;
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
            createTopics();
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
        registry.add("spring.datasource.url", POSTGRESQL_CONTAINER::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRESQL_CONTAINER::getUsername);
        registry.add("spring.datasource.password", POSTGRESQL_CONTAINER::getPassword);
        registry.add("spring.flyway.enabled", () -> false);
        registry.add("MODE", () -> EXECUTION_MODE);
        registry.add("LEASE_DURATION_SECONDS", () -> "30");
        registry.add("LEASE_RENEW_SECONDS", () -> "10");
        registry.add("MAX_RETRIES_DEFAULT", () -> "5");
        registry.add("DB_HOST", POSTGRESQL_CONTAINER::getHost);
        registry.add("DB_PORT", () -> Integer.toString(POSTGRESQL_CONTAINER.getMappedPort(5432)));
        registry.add("DB_NAME", POSTGRESQL_CONTAINER::getDatabaseName);
        registry.add("DB_USER", POSTGRESQL_CONTAINER::getUsername);
        registry.add("DB_PASSWORD", POSTGRESQL_CONTAINER::getPassword);
        registry.add("KAFKA_BOOTSTRAP_SERVERS", KAFKA_CONTAINER::getBootstrapServers);
        registry.add("KAFKA_PRODUCER_RETRIES", () -> "3");
        registry.add("KAFKA_READY_TOPIC_PARTITIONS", () -> "3");
        registry.add("KAFKA_EVENTS_TOPIC_PARTITIONS", () -> "3");
        registry.add("KAFKA_DLQ_TOPIC_PARTITIONS", () -> "3");
        registry.add("KAFKA_TOPIC_REPLICATION_FACTOR", () -> "1");
        registry.add("KAFKA_WORKER_GROUP_ID", () -> WORKER_GROUP_ID);
        registry.add("KAFKA_MAX_POLL_RECORDS", () -> "10");
        registry.add("KAFKA_MAX_POLL_INTERVAL_MS", () -> "300000");
        registry.add("KAFKA_AUTO_OFFSET_RESET", () -> KafkaConventions.AUTO_OFFSET_RESET_EARLIEST);
        registry.add("tasks.worker.smoke.enabled", () -> "true");
    }

    @BeforeAll
    void setUpInfrastructure() throws Exception {
        Flyway.configure()
                .dataSource(
                        POSTGRESQL_CONTAINER.getJdbcUrl(),
                        POSTGRESQL_CONTAINER.getUsername(),
                        POSTGRESQL_CONTAINER.getPassword())
                .locations("filesystem:" + migrationDirectory().toAbsolutePath())
                .load()
                .migrate();
    }

    private Path migrationDirectory() {
        Path rootRelativePath = Path.of("infra", "db", "migrations");
        if (Files.exists(rootRelativePath)) {
            return rootRelativePath;
        }

        Path moduleRelativePath = Path.of("..", "infra", "db", "migrations");
        if (Files.exists(moduleRelativePath)) {
            return moduleRelativePath;
        }

        throw new IllegalStateException("Could not locate Flyway migrations directory for integration test");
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

    private static void createTopics() throws Exception {
        Map<String, Object> configuration = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_CONTAINER.getBootstrapServers());
        try (AdminClient adminClient = AdminClient.create(configuration)) {
            Set<String> existingTopics = adminClient.listTopics().names().get(15, TimeUnit.SECONDS);
            List<NewTopic> topicsToCreate = new ArrayList<>();
            if (!existingTopics.contains(TopicNames.READY)) {
                topicsToCreate.add(new NewTopic(TopicNames.READY, 3, (short) 1));
            }
            if (!existingTopics.contains(TopicNames.EVENTS)) {
                topicsToCreate.add(new NewTopic(TopicNames.EVENTS, 3, (short) 1));
            }
            if (!existingTopics.contains(TopicNames.DLQ)) {
                topicsToCreate.add(new NewTopic(TopicNames.DLQ, 3, (short) 1));
            }

            if (topicsToCreate.isEmpty()) {
                return;
            }

            try {
                adminClient.createTopics(topicsToCreate).all().get(15, TimeUnit.SECONDS);
            } catch (ExecutionException exception) {
                if (!(exception.getCause() instanceof TopicExistsException)) {
                    throw exception;
                }
            }
        }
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
