package dev.ammarsalman.tasks.worker.handler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import org.junit.jupiter.api.Test;

class CpuBurnTaskHandlerUnitTest {

    @Test
    void executesCpuBurnWithinConfiguredRuntimeCap() throws Exception {
        CpuBurnTaskHandler handler = new CpuBurnTaskHandler(workerProperties(100));

        assertThat(handler.execute(TaskJsonSupport.newObjectMapper().readTree("{\"durationMs\":5}")))
                .isEqualTo(TaskJsonSupport.newObjectMapper().readTree("{\"burnedMs\":5,\"sink\":true}"));
    }

    @Test
    void rejectsMissingOrInvalidDurationPayload() {
        CpuBurnTaskHandler handler = new CpuBurnTaskHandler(workerProperties(100));

        assertThatThrownBy(() -> handler.execute(TaskJsonSupport.newObjectMapper().readTree("{}")))
                .isInstanceOf(InvalidTaskContractException.class)
                .hasMessageContaining("cpu_burn payload.durationMs must be a positive integer");

        assertThatThrownBy(() -> handler.execute(TaskJsonSupport.newObjectMapper().readTree("{\"durationMs\":0}")))
                .isInstanceOf(InvalidTaskContractException.class)
                .hasMessageContaining("cpu_burn payload.durationMs must be positive");

        assertThatThrownBy(() -> handler.execute(TaskJsonSupport.newObjectMapper().readTree("{\"durationMs\":1.5}")))
                .isInstanceOf(InvalidTaskContractException.class)
                .hasMessageContaining("cpu_burn payload.durationMs must be a positive integer");
    }

    @Test
    void rejectsDurationThatExceedsRuntimeCap() {
        CpuBurnTaskHandler handler = new CpuBurnTaskHandler(workerProperties(10));

        assertThatThrownBy(() -> handler.execute(TaskJsonSupport.newObjectMapper().readTree("{\"durationMs\":11}")))
                .isInstanceOf(InvalidTaskContractException.class)
                .hasMessageContaining("cpu_burn payload.durationMs must be less than tasks.worker.max-handler-runtime-ms");

        assertThatThrownBy(() -> handler.execute(TaskJsonSupport.newObjectMapper().readTree("{\"durationMs\":10}")))
                .isInstanceOf(InvalidTaskContractException.class)
                .hasMessageContaining("cpu_burn payload.durationMs must be less than tasks.worker.max-handler-runtime-ms");
    }

    private WorkerProperties workerProperties(int maxHandlerRuntimeMs) {
        WorkerProperties properties = new WorkerProperties();
        properties.getWorker().setMaxHandlerRuntimeMs(maxHandlerRuntimeMs);
        return properties;
    }
}
