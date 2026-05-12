package dev.ammarsalman.tasks.scheduler.reaper;

import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/reaper")
public class ReaperCoordinator {

    private final SchedulerProperties schedulerProperties;

    public ReaperCoordinator(SchedulerProperties schedulerProperties) {
        this.schedulerProperties = schedulerProperties;
    }

    @GetMapping("/status")
    public ReaperStatus status() {
        return new ReaperStatus(
                "scheduler",
                schedulerProperties.getReaperIntervalSeconds(),
                schedulerProperties.getDatabase().getHost());
    }

    public record ReaperStatus(String service, Integer reaperIntervalSeconds, String databaseHost) {
    }
}
