package dev.ammarsalman.tasks.scheduler.config;

import dev.ammarsalman.tasks.common.config.KafkaProperties;
import dev.ammarsalman.tasks.common.kafka.KafkaConventions;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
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
@EnableConfigurationProperties(SchedulerProperties.class)
public class SchedulerConfiguration {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public MeterRegistryCustomizer<MeterRegistry> schedulerCommonTags(SchedulerProperties schedulerProperties) {
        return registry -> {
            registry.config().commonTags(MetricTags.SERVICE, "scheduler", MetricTags.MODE, schedulerProperties.getMode().name());
            if (schedulerProperties.getObservability().isTagExperimentRunId()) {
                registry.config().commonTags(MetricTags.EXPERIMENT_RUN_ID, schedulerProperties.getObservability().getExperimentRunId());
            }
        };
    }

    @Bean
    public KafkaProperties kafkaProperties(SchedulerProperties schedulerProperties) {
        return schedulerProperties.getKafka();
    }

    @Bean
    public RetryBackoffCalculator retryBackoffCalculator(SchedulerProperties schedulerProperties) {
        return new RetryBackoffCalculator(schedulerProperties.getRetry());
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
    public ProducerFactory<String, TaskDlqMessage> taskDlqProducerFactory(KafkaProperties kafkaProperties) {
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

    @Bean
    public KafkaTemplate<String, TaskDlqMessage> taskDlqKafkaTemplate(ProducerFactory<String, TaskDlqMessage> taskDlqProducerFactory) {
        return new KafkaTemplate<>(taskDlqProducerFactory);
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
