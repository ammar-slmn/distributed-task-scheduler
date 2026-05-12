package dev.ammarsalman.tasks.scheduler.dispatch;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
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
    public DispatchStatus status() {
        return new DispatchStatus(
                "scheduler",
                schedulerProperties.getMode(),
                schedulerProperties.getClaimBatchSize(),
                schedulerProperties.getDispatchIntervalSeconds(),
                schedulerProperties.getDispatchTimeoutSeconds());
    }

    public record DispatchStatus(
            String service,
            ExecutionMode mode,
            Integer claimBatchSize,
            Integer dispatchIntervalSeconds,
            Integer dispatchTimeoutSeconds) {
    }
}
