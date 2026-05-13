package dev.ammarsalman.tasks.scheduler.reaper;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class ReaperPollingTrigger {

    private final ExpiredLeaseRecoveryService expiredLeaseRecoveryService;
    private final StaleDispatchRecoveryService staleDispatchRecoveryService;
    private final OrphanExhaustedRecoveryService orphanExhaustedRecoveryService;

    public ReaperPollingTrigger(
            ExpiredLeaseRecoveryService expiredLeaseRecoveryService,
            StaleDispatchRecoveryService staleDispatchRecoveryService,
            OrphanExhaustedRecoveryService orphanExhaustedRecoveryService
    ) {
        this.expiredLeaseRecoveryService = expiredLeaseRecoveryService;
        this.staleDispatchRecoveryService = staleDispatchRecoveryService;
        this.orphanExhaustedRecoveryService = orphanExhaustedRecoveryService;
    }

    @Scheduled(fixedDelayString = "${tasks.reaper-interval-seconds}000")
    public void poll() {
        expiredLeaseRecoveryService.recoverExpiredLeases();
        staleDispatchRecoveryService.recoverStaleDispatches();
        orphanExhaustedRecoveryService.recoverOrphanExhausted();
    }
}
