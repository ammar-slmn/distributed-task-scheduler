package dev.ammarsalman.tasks.scheduler.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class SchedulerTaskDlqPublisher {

    private final KafkaTemplate<String, TaskDlqMessage> taskDlqKafkaTemplate;

    public SchedulerTaskDlqPublisher(KafkaTemplate<String, TaskDlqMessage> taskDlqKafkaTemplate) {
        this.taskDlqKafkaTemplate = taskDlqKafkaTemplate;
    }

    public void publish(TaskDlqMessage message) {
        taskDlqKafkaTemplate.send(TopicNames.DLQ, Long.toString(message.taskId()), message);
    }
}
