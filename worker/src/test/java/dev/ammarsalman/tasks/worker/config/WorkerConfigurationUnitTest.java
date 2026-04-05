package dev.ammarsalman.tasks.worker.config;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;

class WorkerConfigurationUnitTest {

    @Test
    void configuresManualCommitAndBoundedPolling() {
        WorkerConfiguration configuration = new WorkerConfiguration();
        KafkaProperties kafkaProperties = kafkaProperties();

        ConsumerFactory<String, ReadyTaskMessage> consumerFactory = configuration.readyTaskConsumerFactory(kafkaProperties);

        assertThat(((DefaultKafkaConsumerFactory<String, ReadyTaskMessage>) consumerFactory).getConfigurationProperties())
                .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "worker-group")
                .containsEntry(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false)
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 12)
                .containsEntry(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 345000)
                .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, KafkaConventions.AUTO_OFFSET_RESET_EARLIEST);

        assertThat(configuration.readyTaskListenerContainerFactory(consumerFactory)
                .getContainerProperties()
                .getAckMode()).isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
    }

    @Test
    void configuresTaskEventAndDlqProducers() {
        WorkerConfiguration configuration = new WorkerConfiguration();
        KafkaProperties kafkaProperties = kafkaProperties();
        kafkaProperties.setProducerRetries(4);

        ProducerFactory<String, TaskEventMessage> eventProducerFactory = configuration.taskEventProducerFactory(kafkaProperties);
        ProducerFactory<String, TaskDlqMessage> dlqProducerFactory = configuration.taskDlqProducerFactory(kafkaProperties);

        assertThat(((DefaultKafkaProducerFactory<String, TaskEventMessage>) eventProducerFactory).getConfigurationProperties())
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                .containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class)
                .containsEntry(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL)
                .containsEntry(ProducerConfig.RETRIES_CONFIG, 4);

        assertThat(((DefaultKafkaProducerFactory<String, TaskDlqMessage>) dlqProducerFactory).getConfigurationProperties())
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                .containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class)
                .containsEntry(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL)
                .containsEntry(ProducerConfig.RETRIES_CONFIG, 4);
    }

    private KafkaProperties kafkaProperties() {
        KafkaProperties kafkaProperties = new KafkaProperties();
        kafkaProperties.setBootstrapServers("localhost:9092");
        kafkaProperties.setWorkerGroupId("worker-group");
        kafkaProperties.setMaxPollRecords(12);
        kafkaProperties.setMaxPollIntervalMs(345000);
        kafkaProperties.setAutoOffsetReset(KafkaConventions.AUTO_OFFSET_RESET_EARLIEST);
        kafkaProperties.setProducerRetries(3);
        return kafkaProperties;
    }
}
