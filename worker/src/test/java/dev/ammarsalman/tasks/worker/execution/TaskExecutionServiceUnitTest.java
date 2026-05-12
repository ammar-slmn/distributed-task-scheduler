package dev.ammarsalman.tasks.worker.execution;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import org.junit.jupiter.api.Test;

class TaskExecutionServiceUnitTest {

    @Test
    void statusReturnsHybridConfigurationValues() {
        WorkerProperties workerProperties = new WorkerProperties();
        workerProperties.setMode(ExecutionMode.HYBRID_LEASED);
        workerProperties.setLeaseDurationSeconds(30);
        workerProperties.setLeaseRenewSeconds(10);
        workerProperties.setMaxRetriesDefault(5);

        TaskExecutionService service = new TaskExecutionService(workerProperties);
        TaskExecutionService.ExecutionStatus status = service.status();

        assertThat(status.leaseDurationSeconds()).isEqualTo(30);
        assertThat(status.leaseRenewSeconds()).isEqualTo(10);
        assertThat(status.maxRetriesDefault()).isEqualTo(5);
    }

    @Test
    void statusAllowsNullHybridOnlyValuesOutsideHybridMode() {
        WorkerProperties workerProperties = new WorkerProperties();
        workerProperties.setMode(ExecutionMode.KAFKA_ONLY_B2);
        workerProperties.setMaxRetriesDefault(5);

        TaskExecutionService service = new TaskExecutionService(workerProperties);
        TaskExecutionService.ExecutionStatus status = service.status();

        assertThat(status.leaseDurationSeconds()).isNull();
        assertThat(status.leaseRenewSeconds()).isNull();
        assertThat(status.maxRetriesDefault()).isEqualTo(5);
    }
}
