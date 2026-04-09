package dev.ammarsalman.tasks.scheduler.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import java.util.concurrent.ExecutionException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class SchedulerTaskDlqPublisher {

    private final KafkaTemplate<String, TaskDlqMessage> taskDlqKafkaTemplate;

    public SchedulerTaskDlqPublisher(KafkaTemplate<String, TaskDlqMessage> taskDlqKafkaTemplate) {
        this.taskDlqKafkaTemplate = taskDlqKafkaTemplate;
    }

    public void publish(TaskDlqMessage message) {
        try {
            taskDlqKafkaTemplate.send(TopicNames.DLQ, Long.toString(message.taskId()), message)
                    .get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing scheduler task DLQ message", exception);
        } catch (ExecutionException exception) {
            throw new IllegalStateException("Failed to publish scheduler task DLQ message", exception);
        }
    }
}
