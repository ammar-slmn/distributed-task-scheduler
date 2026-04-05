package dev.ammarsalman.tasks.worker.smoke;

import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import java.util.EnumSet;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(prefix = "tasks.worker.smoke", name = "enabled", havingValue = "true")
public class ReadyTaskSmokeService {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReadyTaskSmokeService.class);
    private static final EnumSet<TaskStatus> CONCLUSIVE_NON_RUNNABLE_STATUSES = EnumSet.of(TaskStatus.SUCCEEDED, TaskStatus.DEAD);

    private final WorkerTaskRepository workerTaskRepository;
    private final ReadyTaskSmokeTracker readyTaskSmokeTracker;

    public ReadyTaskSmokeService(
            WorkerTaskRepository workerTaskRepository,
            ReadyTaskSmokeTracker readyTaskSmokeTracker
    ) {
        this.workerTaskRepository = workerTaskRepository;
        this.readyTaskSmokeTracker = readyTaskSmokeTracker;
    }

    public void process(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        Optional<TaskStatus> taskStatus = workerTaskRepository.findById(message.taskId())
                .map(dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord::status);
        readyTaskSmokeTracker.recordCheckedTask(message.taskId(), taskStatus);

        LOGGER.info(
                "Smoke consumer checked ready task message: taskId={}, taskType={}, correlationId={}, taskStatus={}",
                message.taskId(),
                message.taskType(),
                message.correlationId(),
                taskStatus.map(TaskStatus::name).orElse("MISSING"));

        if (taskStatus.isEmpty()) {
            throw new IllegalStateException("Ready task message is not yet backed by an authoritative DB row for taskId=" + message.taskId());
        }

        if (!CONCLUSIVE_NON_RUNNABLE_STATUSES.contains(taskStatus.get())) {
            throw new IllegalStateException(
                    "Ready task message remains runnable for smoke-mode taskId=" + message.taskId()
                            + ", status=" + taskStatus.get());
        }

        acknowledgment.acknowledge();
        readyTaskSmokeTracker.recordAcknowledgedTask(message.taskId());
    }
}
