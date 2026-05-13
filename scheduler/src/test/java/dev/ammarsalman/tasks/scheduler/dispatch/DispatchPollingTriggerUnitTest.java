package dev.ammarsalman.tasks.scheduler.dispatch;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

class DispatchPollingTriggerUnitTest {

    @Test
    void pollInvokesDispatchService() {
        SchedulerDispatchService dispatchService = mock(SchedulerDispatchService.class);
        DispatchPollingTrigger trigger = new DispatchPollingTrigger(dispatchService);

        trigger.poll();

        verify(dispatchService).dispatchDueTasks();
    }

    @Test
    void pollPropagatesDispatchFailure() {
        SchedulerDispatchService dispatchService = mock(SchedulerDispatchService.class);
        DispatchPollingTrigger trigger = new DispatchPollingTrigger(dispatchService);
        doThrow(new IllegalStateException("dispatch failed")).when(dispatchService).dispatchDueTasks();

        assertThrows(IllegalStateException.class, trigger::poll);

        verify(dispatchService).dispatchDueTasks();
    }
}
