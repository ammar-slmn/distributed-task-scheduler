package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/execution")
public class TaskExecutionService {

    private final WorkerProperties workerProperties;

    public TaskExecutionService(WorkerProperties workerProperties) {
        this.workerProperties = workerProperties;
    }

    @GetMapping("/status")
    public ExecutionStatus status() {
        return new ExecutionStatus(
                workerProperties.getLeaseDurationSeconds(),
                workerProperties.getLeaseRenewSeconds(),
                workerProperties.getMaxRetriesDefault());
    }

    public record ExecutionStatus(Integer leaseDurationSeconds, Integer leaseRenewSeconds, Integer maxRetriesDefault) {
    }
}
