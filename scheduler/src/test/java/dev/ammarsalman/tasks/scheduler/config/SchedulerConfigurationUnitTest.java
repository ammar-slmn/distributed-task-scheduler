package dev.ammarsalman.tasks.scheduler.config;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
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

    @Test
    void configuresEventAndDlqProducerReliabilitySettings() {
        SchedulerConfiguration configuration = new SchedulerConfiguration();
        KafkaProperties kafkaProperties = new KafkaProperties();
        kafkaProperties.setBootstrapServers("localhost:9092");
        kafkaProperties.setProducerRetries(5);

        ProducerFactory<String, TaskEventMessage> eventProducerFactory = configuration.taskEventProducerFactory(kafkaProperties);
        ProducerFactory<String, TaskDlqMessage> dlqProducerFactory = configuration.taskDlqProducerFactory(kafkaProperties);

        assertThat(((DefaultKafkaProducerFactory<String, TaskEventMessage>) eventProducerFactory).getConfigurationProperties())
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                .containsEntry(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL)
                .containsEntry(ProducerConfig.RETRIES_CONFIG, 5);

        assertThat(((DefaultKafkaProducerFactory<String, TaskDlqMessage>) dlqProducerFactory).getConfigurationProperties())
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                .containsEntry(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL)
                .containsEntry(ProducerConfig.RETRIES_CONFIG, 5);
    }

    @Test
    void providesSharedRetryBackoffCalculator() {
        SchedulerProperties properties = new SchedulerProperties();
        properties.getRetry().setBackoffBaseMs(1000);
        properties.getRetry().setBackoffMultiplier(2.0);
        properties.getRetry().setBackoffMaxMs(60000);
        properties.getRetry().setBackoffJitterEnabled(false);

        RetryBackoffCalculator calculator = new SchedulerConfiguration().retryBackoffCalculator(properties);

        assertThat(calculator.calculateDelay(1).toMillis()).isEqualTo(1000);
        assertThat(calculator.calculateDelay(3).toMillis()).isEqualTo(4000);
    }
}
