package dev.ammarsalman.tasks.testsupport.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;
import org.springframework.test.context.DynamicPropertyRegistry;

public final class TaskKafkaIntegrationTestSupport {

    private TaskKafkaIntegrationTestSupport() {
    }

    public static void registerKafkaBrokerAndTopicEnv(
            DynamicPropertyRegistry registry,
            Supplier<String> bootstrapServers,
            int partitions,
            short replicationFactor) {

        registry.add("KAFKA_BOOTSTRAP_SERVERS", bootstrapServers::get);
        registry.add("KAFKA_PRODUCER_RETRIES", () -> "3");
        registry.add("KAFKA_READY_TOPIC_PARTITIONS", () -> Integer.toString(partitions));
        registry.add("KAFKA_EVENTS_TOPIC_PARTITIONS", () -> Integer.toString(partitions));
        registry.add("KAFKA_DLQ_TOPIC_PARTITIONS", () -> Integer.toString(partitions));
        registry.add("KAFKA_TOPIC_REPLICATION_FACTOR", () -> Short.toString(replicationFactor));
    }

    public static void createTaskTopics(String bootstrapServers, int partitions, short replicationFactor) throws Exception {
        Map<String, Object> configuration = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try (AdminClient adminClient = AdminClient.create(configuration)) {
            List<NewTopic> topics = List.of(
                    new NewTopic(TopicNames.READY, partitions, replicationFactor),
                    new NewTopic(TopicNames.EVENTS, partitions, replicationFactor),
                    new NewTopic(TopicNames.DLQ, partitions, replicationFactor));
            try {
                adminClient.createTopics(topics).all().get(15, TimeUnit.SECONDS);
            } catch (java.util.concurrent.ExecutionException exception) {
                if (!(exception.getCause() instanceof TopicExistsException)) {
                    throw exception;
                }
            }
        }
    }
}
