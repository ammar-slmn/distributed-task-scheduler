package dev.ammarsalman.tasks.api.config;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.kafka.TaskKafkaClientSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.springframework.boot.actuate.autoconfigure.metrics.MeterRegistryCustomizer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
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
        return registry -> registry.config().commonTags(MetricTags.SERVICE, "api", MetricTags.MODE, apiProperties.getMode().name());
    }

    @Bean
    public ProducerFactory<String, ReadyTaskMessage> readyTaskProducerFactory(KafkaProperties kafkaProperties) {
        return TaskKafkaClientSupport.producerFactory(kafkaProperties);
    }

    @Bean
    public ProducerFactory<String, TaskEventMessage> taskEventProducerFactory(KafkaProperties kafkaProperties) {
        return TaskKafkaClientSupport.producerFactory(kafkaProperties);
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
}
