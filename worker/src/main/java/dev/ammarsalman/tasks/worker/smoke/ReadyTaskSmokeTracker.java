package dev.ammarsalman.tasks.worker.smoke;

import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(prefix = "tasks.worker.smoke", name = "enabled", havingValue = "true")
public class ReadyTaskSmokeTracker {

    private static final int MAX_TRACKED_TASKS = 256;

    private final Map<Long, CountDownLatch> acknowledgedTasks = new ConcurrentHashMap<>();
    private final Map<Long, Optional<TaskStatus>> checkedTaskStatuses = new ConcurrentHashMap<>();
    private final Deque<Long> trackedTaskIds = new ArrayDeque<>();

    public synchronized void recordCheckedTask(long taskId, Optional<TaskStatus> taskStatus) {
        checkedTaskStatuses.put(taskId, taskStatus);
        track(taskId);
    }

    public synchronized void recordAcknowledgedTask(long taskId) {
        acknowledgedTasks.computeIfAbsent(taskId, ignored -> new CountDownLatch(1)).countDown();
        track(taskId);
    }

    public boolean awaitAcknowledgedTask(long taskId, Duration timeout) throws InterruptedException {
        CountDownLatch latch = acknowledgedTasks.computeIfAbsent(taskId, ignored -> new CountDownLatch(1));
        boolean acknowledged = latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (acknowledged) {
            acknowledgedTasks.remove(taskId);
        }
        return acknowledged;
    }

    public Optional<TaskStatus> checkedTaskStatus(long taskId) {
        Optional<TaskStatus> taskStatus = checkedTaskStatuses.remove(taskId);
        return taskStatus != null ? taskStatus : Optional.empty();
    }

    private void track(long taskId) {
        trackedTaskIds.addLast(taskId);
        while (trackedTaskIds.size() > MAX_TRACKED_TASKS) {
            Long evictedTaskId = trackedTaskIds.removeFirst();
            acknowledgedTasks.remove(evictedTaskId);
            checkedTaskStatuses.remove(evictedTaskId);
        }
    }
}
