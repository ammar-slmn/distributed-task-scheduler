package dev.ammarsalman.tasks.scheduler.config;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;

class SchedulerConfigurationUnitTest {

    @Test
    void configuresReadyProducerReliabilitySettings() {
        SchedulerConfiguration configuration = new SchedulerConfiguration();
        KafkaProperties kafkaProperties = new KafkaProperties();
        kafkaProperties.setBootstrapServers("localhost:9092");
        kafkaProperties.setProducerRetries(5);

        ProducerFactory<String, ReadyTaskMessage> producerFactory = configuration.readyTaskProducerFactory(kafkaProperties);

        assertThat(((DefaultKafkaProducerFactory<String, ReadyTaskMessage>) producerFactory).getConfigurationProperties())
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                .containsEntry(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL)
                .containsEntry(ProducerConfig.RETRIES_CONFIG, 5);
    }
}
