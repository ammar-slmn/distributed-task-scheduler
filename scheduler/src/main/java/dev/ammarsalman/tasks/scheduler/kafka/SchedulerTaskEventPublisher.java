package dev.ammarsalman.tasks.scheduler.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class SchedulerTaskEventPublisher {

    private final KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate;

    public SchedulerTaskEventPublisher(KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate) {
        this.taskEventKafkaTemplate = taskEventKafkaTemplate;
    }

    public void publish(TaskEventMessage message) {
        taskEventKafkaTemplate.send(TopicNames.EVENTS, Long.toString(message.taskId()), message);
    }
}
