package dev.ammarsalman.tasks.scheduler.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.kafka.TaskKafkaClientSupport;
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
        TaskKafkaClientSupport.publishSync(
                taskDlqKafkaTemplate,
                TopicNames.DLQ,
                Long.toString(message.taskId()),
                message,
                "scheduler task DLQ message");
    }
}
