package dev.ammarsalman.tasks.scheduler.dispatch;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.repository.DispatchableTaskRecord;
import dev.ammarsalman.tasks.scheduler.repository.TaskDispatchRepository;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import org.springframework.stereotype.Service;

@Service
public class SchedulerDispatchService {

    private final TaskDispatchRepository repository;
    private final SchedulerReadyTaskPublisher readyTaskPublisher;
    private final SchedulerProperties schedulerProperties;
    private final Clock clock;

    public SchedulerDispatchService(
            TaskDispatchRepository repository,
            SchedulerReadyTaskPublisher readyTaskPublisher,
            SchedulerProperties schedulerProperties,
            Clock clock) {

        this.repository = repository;
        this.readyTaskPublisher = readyTaskPublisher;
        this.schedulerProperties = schedulerProperties;
        this.clock = clock;
    }

    public int dispatchDueTasks() {
        int publishedCount = 0;

        while (true) {
            List<DispatchableTaskRecord> claimedTasks = repository.claimDueTasks(schedulerProperties.getClaimBatchSize());
            if (claimedTasks.isEmpty()) {
                return publishedCount;
            }

            for (DispatchableTaskRecord claimedTask : claimedTasks) {
                DispatchableTaskRecord taskToPublish = reloadClaimedTaskForPublish(claimedTask);
                if (taskToPublish == null) {
                    continue;
                }

                readyTaskPublisher.publish(new ReadyTaskMessage(
                        taskToPublish.id(),
                        taskToPublish.taskType(),
                        taskToPublish.correlationId(),
                        clock.instant()));
                publishedCount += 1;
            }
        }
    }

    private DispatchableTaskRecord reloadClaimedTaskForPublish(DispatchableTaskRecord claimedTask) {
        DispatchableTaskRecord currentTask = repository.findById(claimedTask.id())
                .orElseThrow(() -> new IllegalStateException("Claimed task %d could not be reloaded".formatted(claimedTask.id())));

        if (currentTask.status() == TaskStatus.DEAD
                && currentTask.deadReason() == DeadReason.CANCELLED
                && currentTask.dispatchedAt() == null) {
            return null;
        }

        if (currentTask.status() != claimedTask.status() || !Objects.equals(currentTask.dispatchedAt(), claimedTask.dispatchedAt())) {
            throw new IllegalStateException(
                    "Claim marker mismatch before publish for task %d".formatted(claimedTask.id()));
        }

        return currentTask;
    }
}
