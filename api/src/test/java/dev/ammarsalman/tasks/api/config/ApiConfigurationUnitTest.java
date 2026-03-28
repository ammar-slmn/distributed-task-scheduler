package dev.ammarsalman.tasks.api.config;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;

class ApiConfigurationUnitTest {

    @Test
    void configuresProducerReliabilitySettings() {
        ApiConfiguration configuration = new ApiConfiguration();
        KafkaProperties kafkaProperties = new KafkaProperties();
        kafkaProperties.setBootstrapServers("localhost:9092");
        kafkaProperties.setProducerRetries(4);

        ProducerFactory<String, ReadyTaskMessage> readyProducerFactory =
                configuration.readyTaskProducerFactory(kafkaProperties);
        ProducerFactory<String, TaskEventMessage> producerFactory =
                configuration.taskEventProducerFactory(kafkaProperties);

        assertThat(((DefaultKafkaProducerFactory<String, ReadyTaskMessage>) readyProducerFactory).getConfigurationProperties())
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                .containsEntry(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL)
                .containsEntry(ProducerConfig.RETRIES_CONFIG, 4);

        assertThat(((DefaultKafkaProducerFactory<String, TaskEventMessage>) producerFactory).getConfigurationProperties())
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                .containsEntry(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL)
                .containsEntry(ProducerConfig.RETRIES_CONFIG, 4);
    }
}
