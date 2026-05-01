package dev.ammarsalman.tasks.worker.config;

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
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.actuate.autoconfigure.metrics.MeterRegistryCustomizer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;

@Configuration
@EnableConfigurationProperties(WorkerProperties.class)
public class WorkerConfiguration {

    @Bean
    public KafkaProperties kafkaProperties(WorkerProperties workerProperties) {
        return workerProperties.getKafka();
    }

    @Bean
    public RetryBackoffCalculator retryBackoffCalculator(WorkerProperties workerProperties) {
        return new RetryBackoffCalculator(workerProperties.getRetry());
    }

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public MeterRegistryCustomizer<MeterRegistry> workerCommonTags(WorkerProperties workerProperties) {
        return registry -> {
            registry.config().commonTags(MetricTags.SERVICE, "worker", MetricTags.MODE, workerProperties.getMode().name());
            if (workerProperties.getObservability().isTagExperimentRunId()) {
                registry.config().commonTags(MetricTags.EXPERIMENT_RUN_ID, workerProperties.getObservability().getExperimentRunId());
            }
        };
    }

    @Bean
    public String workerIdentity() {
        return UUID.randomUUID().toString();
    }

    @Bean(destroyMethod = "shutdownNow")
    public ExecutorService taskHandlerExecutor() {
        return Executors.newSingleThreadExecutor(new CustomizableThreadFactory("worker-handler-"));
    }

    @Bean
    public ConsumerFactory<String, ReadyTaskMessage> readyTaskConsumerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> configuration = new HashMap<>();
        configuration.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        configuration.put(ConsumerConfig.GROUP_ID_CONFIG, kafkaProperties.getWorkerGroupId());
        configuration.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        configuration.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        configuration.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, kafkaProperties.getMaxPollRecords());
        configuration.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, kafkaProperties.getMaxPollIntervalMs());
        configuration.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, kafkaProperties.getAutoOffsetReset());

        return new DefaultKafkaConsumerFactory<>(
                configuration,
                new StringDeserializer(),
                TaskJsonSupport.newDeserializer(ReadyTaskMessage.class));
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
    public KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate(ProducerFactory<String, TaskEventMessage> taskEventProducerFactory) {
        return new KafkaTemplate<>(taskEventProducerFactory);
    }

    @Bean
    public KafkaTemplate<String, TaskDlqMessage> taskDlqKafkaTemplate(ProducerFactory<String, TaskDlqMessage> taskDlqProducerFactory) {
        return new KafkaTemplate<>(taskDlqProducerFactory);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, ReadyTaskMessage> readyTaskListenerContainerFactory(ConsumerFactory<String, ReadyTaskMessage> readyTaskConsumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, ReadyTaskMessage> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(readyTaskConsumerFactory);
        factory.setMissingTopicsFatal(false);
        factory.setConcurrency(1);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        return factory;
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
