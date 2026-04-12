package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import java.util.LinkedHashMap;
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
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("leaseDurationSeconds", workerProperties.getLeaseDurationSeconds());
        status.put("leaseRenewSeconds", workerProperties.getLeaseRenewSeconds());
        status.put("maxRetriesDefault", workerProperties.getMaxRetriesDefault());
        return status;
    }
}
