package dev.ammarsalman.tasks.api.config;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

@Configuration
@EnableConfigurationProperties(ApiProperties.class)
public class ApiConfiguration {

    @Bean
    public KafkaProperties kafkaProperties(ApiProperties apiProperties) {
        return apiProperties.getKafka();
    }

    @Bean
    public ProducerFactory<String, TaskEventMessage> taskEventProducerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> configuration = new HashMap<>();
        configuration.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        configuration.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configuration.put(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL);
        configuration.put(ProducerConfig.RETRIES_CONFIG, kafkaProperties.getProducerRetries());

        return new DefaultKafkaProducerFactory<>(configuration, new StringSerializer(), TaskJsonSupport.newSerializer());
    }

    @Bean
    public KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate(ProducerFactory<String, TaskEventMessage> taskEventProducerFactory) {
        return new KafkaTemplate<>(taskEventProducerFactory);
    }
}
