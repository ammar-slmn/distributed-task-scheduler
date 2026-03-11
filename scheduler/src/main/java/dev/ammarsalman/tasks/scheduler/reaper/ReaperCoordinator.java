package dev.ammarsalman.tasks.scheduler.reaper;

import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import java.util.Map;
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
    public Map<String, Object> status() {
        return Map.of(
                "service", "scheduler",
                "reaperIntervalSeconds", schedulerProperties.getReaperIntervalSeconds(),
                "databaseHost", schedulerProperties.getDatabase().getHost());
    }
}
