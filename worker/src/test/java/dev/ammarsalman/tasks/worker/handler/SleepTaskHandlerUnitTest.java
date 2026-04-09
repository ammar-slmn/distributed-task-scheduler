package dev.ammarsalman.tasks.worker.handler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import org.junit.jupiter.api.Test;

class SleepTaskHandlerUnitTest {

    @Test
    void executesSleepWithinConfiguredRuntimeCap() throws Exception {
        SleepTaskHandler handler = new SleepTaskHandler(workerProperties(100));

        assertThat(handler.execute(TaskJsonSupport.newObjectMapper().readTree("{\"durationMs\":5}")))
                .isEqualTo(TaskJsonSupport.newObjectMapper().readTree("{\"sleptMs\":5}"));
    }

    @Test
    void rejectsMissingOrInvalidDurationPayload() {
        SleepTaskHandler handler = new SleepTaskHandler(workerProperties(100));

        assertThatThrownBy(() -> handler.execute(TaskJsonSupport.newObjectMapper().readTree("{}")))
                .isInstanceOf(InvalidTaskContractException.class)
                .hasMessageContaining("sleep payload.durationMs must be a positive integer");

        assertThatThrownBy(() -> handler.execute(TaskJsonSupport.newObjectMapper().readTree("{\"durationMs\":1.5}")))
                .isInstanceOf(InvalidTaskContractException.class)
                .hasMessageContaining("sleep payload.durationMs must be a positive integer");

        assertThatThrownBy(() -> handler.execute(TaskJsonSupport.newObjectMapper().readTree("{\"durationMs\":100}")))
                .isInstanceOf(InvalidTaskContractException.class)
                .hasMessageContaining("sleep payload.durationMs must be less than tasks.worker.max-handler-runtime-ms");
    }

    private WorkerProperties workerProperties(int maxHandlerRuntimeMs) {
        WorkerProperties properties = new WorkerProperties();
        properties.getWorker().setMaxHandlerRuntimeMs(maxHandlerRuntimeMs);
        return properties;
    }
}
