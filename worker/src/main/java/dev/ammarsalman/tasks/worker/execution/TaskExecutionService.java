package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import java.util.Map;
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
    public Map<String, Object> status() {
        return Map.of(
                "leaseDurationSeconds", workerProperties.getLeaseDurationSeconds(),
                "leaseRenewSeconds", workerProperties.getLeaseRenewSeconds(),
                "maxRetriesDefault", workerProperties.getMaxRetriesDefault());
    }
}
