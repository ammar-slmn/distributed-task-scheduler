package dev.ammarsalman.tasks.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ammarsalman.tasks.common.TaskTypes;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import org.springframework.stereotype.Component;

@Component
public class CpuBurnTaskHandler implements TaskHandler {

    public static final String TASK_TYPE = TaskTypes.CPU_BURN;

    private final ObjectMapper objectMapper = TaskJsonSupport.newObjectMapper();
    private final WorkerProperties workerProperties;

    public CpuBurnTaskHandler(WorkerProperties workerProperties) {
        this.workerProperties = workerProperties;
    }

    @Override
    public JsonNode execute(JsonNode payload) throws InterruptedException {
        int durationMs = DurationPayloadValidator.durationMs(TASK_TYPE, payload, workerProperties.getWorker().getMaxHandlerRuntimeMs());
        long deadline = System.nanoTime() + durationMs * 1_000_000L;
        long sink = 0L;

        while (System.nanoTime() < deadline) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("cpu_burn execution interrupted");
            }
            sink ^= System.nanoTime();
        }

        return objectMapper.createObjectNode()
                .put("burnedMs", durationMs)
                .put("sink", sink != 0L);
    }
}
