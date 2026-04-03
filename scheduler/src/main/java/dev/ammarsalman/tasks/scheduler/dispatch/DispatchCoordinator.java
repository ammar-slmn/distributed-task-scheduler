package dev.ammarsalman.tasks.scheduler.dispatch;

import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/dispatch")
public class DispatchCoordinator {

    private final SchedulerProperties schedulerProperties;

    public DispatchCoordinator(SchedulerProperties schedulerProperties) {
        this.schedulerProperties = schedulerProperties;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return Map.of(
                "service", "scheduler",
                "mode", schedulerProperties.getMode().name(),
                "claimBatchSize", schedulerProperties.getClaimBatchSize(),
                "dispatchIntervalSeconds", schedulerProperties.getDispatchIntervalSeconds(),
                "dispatchTimeoutSeconds", schedulerProperties.getDispatchTimeoutSeconds());
    }
}
