package dev.ammarsalman.tasks.worker.smoke;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "tasks.worker.smoke", name = "enabled", havingValue = "true")
public class ReadyTaskSmokeConsumer {

    private final ReadyTaskSmokeService readyTaskSmokeService;

    public ReadyTaskSmokeConsumer(ReadyTaskSmokeService readyTaskSmokeService) {
        this.readyTaskSmokeService = readyTaskSmokeService;
    }

    @KafkaListener(topics = TopicNames.READY, containerFactory = "readyTaskListenerContainerFactory")
    public void consume(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        readyTaskSmokeService.process(message, acknowledgment);
    }
}
