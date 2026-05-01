package dev.ammarsalman.tasks.api.config;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.actuate.autoconfigure.metrics.MeterRegistryCustomizer;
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
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public MeterRegistryCustomizer<MeterRegistry> apiCommonTags(ApiProperties apiProperties) {
        return registry -> {
            registry.config().commonTags(MetricTags.SERVICE, "api", MetricTags.MODE, apiProperties.getMode().name());
            if (apiProperties.getObservability().isTagExperimentRunId()) {
                registry.config().commonTags(MetricTags.EXPERIMENT_RUN_ID, apiProperties.getObservability().getExperimentRunId());
            }
        };
    }

    @Bean
    public ProducerFactory<String, ReadyTaskMessage> readyTaskProducerFactory(KafkaProperties kafkaProperties) {
        return new DefaultKafkaProducerFactory<>(producerConfiguration(kafkaProperties), new StringSerializer(), TaskJsonSupport.newSerializer());
    }

    @Bean
    public ProducerFactory<String, TaskEventMessage> taskEventProducerFactory(KafkaProperties kafkaProperties) {
        return new DefaultKafkaProducerFactory<>(producerConfiguration(kafkaProperties), new StringSerializer(), TaskJsonSupport.newSerializer());
    }

    @Bean
    public KafkaTemplate<String, ReadyTaskMessage> readyTaskKafkaTemplate(
            ProducerFactory<String, ReadyTaskMessage> readyTaskProducerFactory) {
        return new KafkaTemplate<>(readyTaskProducerFactory);
    }

    @Bean
    public KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate(ProducerFactory<String, TaskEventMessage> taskEventProducerFactory) {
        return new KafkaTemplate<>(taskEventProducerFactory);
    }

    private Map<String, Object> producerConfiguration(KafkaProperties kafkaProperties) {
        Map<String, Object> configuration = new HashMap<>();
        configuration.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        configuration.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configuration.put(ProducerConfig.ACKS_CONFIG, KafkaConventions.PRODUCER_ACKS_ALL);
        configuration.put(ProducerConfig.RETRIES_CONFIG, kafkaProperties.getProducerRetries());
        return configuration;
    }
}
