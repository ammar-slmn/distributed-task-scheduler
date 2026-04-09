package dev.ammarsalman.tasks.worker.handler;

import java.util.Map;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class TaskHandlerRegistry {

    private final Map<String, TaskHandler> handlers;

    public TaskHandlerRegistry(
            SleepTaskHandler sleepTaskHandler,
            CpuBurnTaskHandler cpuBurnTaskHandler,
            PoisonFailTaskHandler poisonFailTaskHandler
    ) {
        this.handlers = Map.of(
                SleepTaskHandler.TASK_TYPE, sleepTaskHandler,
                CpuBurnTaskHandler.TASK_TYPE, cpuBurnTaskHandler,
                PoisonFailTaskHandler.TASK_TYPE, poisonFailTaskHandler
        );
    }

    public Optional<TaskHandler> find(String taskType) {
        return Optional.ofNullable(handlers.get(taskType));
    }
}
