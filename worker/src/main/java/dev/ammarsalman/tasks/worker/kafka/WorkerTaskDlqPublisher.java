package dev.ammarsalman.tasks.worker.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.kafka.TaskKafkaClientSupport;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class WorkerTaskDlqPublisher {

    private final KafkaTemplate<String, TaskDlqMessage> taskDlqKafkaTemplate;

    public WorkerTaskDlqPublisher(KafkaTemplate<String, TaskDlqMessage> taskDlqKafkaTemplate) {
        this.taskDlqKafkaTemplate = taskDlqKafkaTemplate;
    }

    public void publish(TaskDlqMessage message) {
        TaskKafkaClientSupport.publishSync(
                taskDlqKafkaTemplate,
                TopicNames.DLQ,
                Long.toString(message.taskId()),
                message,
                "worker DLQ message");
    }
}
