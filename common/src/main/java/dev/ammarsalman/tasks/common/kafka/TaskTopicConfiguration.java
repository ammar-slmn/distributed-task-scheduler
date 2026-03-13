package dev.ammarsalman.tasks.common.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.config.KafkaProperties;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.config.TopicBuilder;

@Configuration(proxyBeanMethods = false)
public class TaskTopicConfiguration {

    @Bean
    public KafkaAdmin kafkaAdmin(KafkaProperties kafkaProperties) {
        Map<String, Object> configuration = new HashMap<>();
        configuration.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        return new KafkaAdmin(configuration);
    }

    @Bean
    public NewTopic readyTopic(KafkaProperties kafkaProperties) {
        return TopicBuilder.name(TopicNames.READY)
                .partitions(kafkaProperties.getReadyTopicPartitions())
                .replicas(kafkaProperties.getTopicReplicationFactor())
                .build();
    }

    @Bean
    public NewTopic eventsTopic(KafkaProperties kafkaProperties) {
        return TopicBuilder.name(TopicNames.EVENTS)
                .partitions(kafkaProperties.getEventsTopicPartitions())
                .replicas(kafkaProperties.getTopicReplicationFactor())
                .build();
    }

    @Bean
    public NewTopic dlqTopic(KafkaProperties kafkaProperties) {
        return TopicBuilder.name(TopicNames.DLQ)
                .partitions(kafkaProperties.getDlqTopicPartitions())
                .replicas(kafkaProperties.getTopicReplicationFactor())
                .build();
    }
}
