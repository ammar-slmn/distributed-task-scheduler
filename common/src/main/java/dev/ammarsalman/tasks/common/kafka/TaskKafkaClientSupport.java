package dev.ammarsalman.tasks.common.kafka;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

public final class TaskKafkaClientSupport {

    private TaskKafkaClientSupport() {
    }

    public static <T> ProducerFactory<String, T> producerFactory(KafkaProperties kafkaProperties) {
        return new DefaultKafkaProducerFactory<>(
                producerConfiguration(kafkaProperties),
                new StringSerializer(),
                TaskJsonSupport.newSerializer());
    }

    public static Map<String, Object> producerConfiguration(KafkaProperties kafkaProperties) {
        Map<String, Object> configuration = new HashMap<>();
        configuration.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        configuration.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configuration.put(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL);
        configuration.put(ProducerConfig.RETRIES_CONFIG, kafkaProperties.getProducerRetries());
        return configuration;
    }

    public static <T> void publishSync(
            KafkaTemplate<String, T> kafkaTemplate,
            String topic,
            String key,
            T message,
            String messageDescription) {
        try {
            kafkaTemplate.send(topic, key, message).get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing " + messageDescription, exception);
        } catch (ExecutionException exception) {
            throw new IllegalStateException("Failed to publish " + messageDescription, exception);
        }
    }
}
