package dev.ammarsalman.tasks.worker.consumer;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.observability.ObservabilityEvents;
import dev.ammarsalman.tasks.worker.execution.WorkerExecutionService;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

public class ReadyTaskExecutionConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReadyTaskExecutionConsumer.class);

    private final WorkerExecutionService workerExecutionService;
    private final WorkerMetrics workerMetrics;

    public ReadyTaskExecutionConsumer(WorkerExecutionService workerExecutionService, WorkerMetrics workerMetrics) {
        this.workerExecutionService = workerExecutionService;
        this.workerMetrics = workerMetrics;
    }

    @KafkaListener(topics = TopicNames.READY, containerFactory = "readyTaskListenerContainerFactory")
    public void consume(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        LOGGER.info("event={}, service=worker, mode={}, experiment_run_id={}, task_id={}, correlation_id={}",
                ObservabilityEvents.TASK_RECORD_CONSUMED,
                workerMetrics.mode(),
                workerMetrics.experimentRunId(),
                message.taskId(),
                message.correlationId());
        workerExecutionService.process(message, acknowledgment);
    }
}
