package dev.ammarsalman.tasks.worker.execution;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import java.util.Map;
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
        Map<String, Object> status = service.status();

        assertThat(status).containsKeys("leaseDurationSeconds", "leaseRenewSeconds", "maxRetriesDefault");
        assertThat(status.get("leaseDurationSeconds")).isEqualTo(30);
        assertThat(status.get("leaseRenewSeconds")).isEqualTo(10);
        assertThat(status.get("maxRetriesDefault")).isEqualTo(5);
    }

    @Test
    void statusAllowsNullHybridOnlyValuesOutsideHybridMode() {
        WorkerProperties workerProperties = new WorkerProperties();
        workerProperties.setMode(ExecutionMode.KAFKA_ONLY_B2);
        workerProperties.setMaxRetriesDefault(5);

        TaskExecutionService service = new TaskExecutionService(workerProperties);
        Map<String, Object> status = service.status();

        assertThat(status).containsKeys("leaseDurationSeconds", "leaseRenewSeconds", "maxRetriesDefault");
        assertThat(status.get("leaseDurationSeconds")).isNull();
        assertThat(status.get("leaseRenewSeconds")).isNull();
        assertThat(status.get("maxRetriesDefault")).isEqualTo(5);
    }
}
