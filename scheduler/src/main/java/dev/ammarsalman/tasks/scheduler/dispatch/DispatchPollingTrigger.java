package dev.ammarsalman.tasks.scheduler.dispatch;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class DispatchPollingTrigger {

    private final SchedulerDispatchService dispatchService;

    public DispatchPollingTrigger(SchedulerDispatchService dispatchService) {
        this.dispatchService = dispatchService;
    }

    @Scheduled(fixedDelayString = "${tasks.dispatch-interval-seconds}000")
    public void poll() {
        dispatchService.dispatchDueTasks();
    }
}
