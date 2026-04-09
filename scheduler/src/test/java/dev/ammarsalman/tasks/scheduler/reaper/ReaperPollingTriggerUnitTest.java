package dev.ammarsalman.tasks.scheduler.reaper;

import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class ReaperPollingTriggerUnitTest {

    @Test
    void pollInvokesAllThreeReaperPassesInOrder() {
        ExpiredLeaseRecoveryService expiredLeaseRecoveryService = mock(ExpiredLeaseRecoveryService.class);
        StaleDispatchRecoveryService staleDispatchRecoveryService = mock(StaleDispatchRecoveryService.class);
        OrphanExhaustedRecoveryService orphanExhaustedRecoveryService = mock(OrphanExhaustedRecoveryService.class);
        ReaperPollingTrigger trigger = new ReaperPollingTrigger(
                expiredLeaseRecoveryService,
                staleDispatchRecoveryService,
                orphanExhaustedRecoveryService);

        trigger.poll();

        InOrder inOrder = inOrder(expiredLeaseRecoveryService, staleDispatchRecoveryService, orphanExhaustedRecoveryService);
        inOrder.verify(expiredLeaseRecoveryService).recoverExpiredLeases();
        inOrder.verify(staleDispatchRecoveryService).recoverStaleDispatches();
        inOrder.verify(orphanExhaustedRecoveryService).recoverOrphanExhausted();
    }

    @Test
    void pollStopsAfterFirstFailureAndSwallowsAfterLogging() {
        ExpiredLeaseRecoveryService expiredLeaseRecoveryService = mock(ExpiredLeaseRecoveryService.class);
        StaleDispatchRecoveryService staleDispatchRecoveryService = mock(StaleDispatchRecoveryService.class);
        OrphanExhaustedRecoveryService orphanExhaustedRecoveryService = mock(OrphanExhaustedRecoveryService.class);
        ReaperPollingTrigger trigger = new ReaperPollingTrigger(
                expiredLeaseRecoveryService,
                staleDispatchRecoveryService,
                orphanExhaustedRecoveryService);
        doThrow(new IllegalStateException("reaper failed")).when(expiredLeaseRecoveryService).recoverExpiredLeases();

        trigger.poll();

        verify(expiredLeaseRecoveryService).recoverExpiredLeases();
        org.mockito.Mockito.verifyNoInteractions(staleDispatchRecoveryService, orphanExhaustedRecoveryService);
    }
}
