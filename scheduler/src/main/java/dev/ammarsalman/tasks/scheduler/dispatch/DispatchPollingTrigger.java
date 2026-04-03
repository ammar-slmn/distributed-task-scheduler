package dev.ammarsalman.tasks.scheduler.dispatch;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class DispatchPollingTrigger {

    private static final Logger LOGGER = LoggerFactory.getLogger(DispatchPollingTrigger.class);

    private final SchedulerDispatchService dispatchService;

    public DispatchPollingTrigger(SchedulerDispatchService dispatchService) {
        this.dispatchService = dispatchService;
    }

    @Scheduled(fixedDelayString = "${tasks.dispatch-interval-seconds}000")
    public void poll() {
        try {
            dispatchService.dispatchDueTasks();
        } catch (RuntimeException exception) {
            LOGGER.warn("Scheduler dispatch poll failed", exception);
        }
    }
}
