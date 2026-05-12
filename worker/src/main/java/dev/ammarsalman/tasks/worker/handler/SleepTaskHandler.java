package dev.ammarsalman.tasks.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.ammarsalman.tasks.common.TaskTypes;
import dev.ammarsalman.tasks.common.kafka.TaskJsonSupport;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import org.springframework.stereotype.Component;

@Component
public class SleepTaskHandler implements TaskHandler {

    public static final String TASK_TYPE = TaskTypes.SLEEP;

    private final ObjectMapper objectMapper = TaskJsonSupport.newObjectMapper();
    private final WorkerProperties workerProperties;

    public SleepTaskHandler(WorkerProperties workerProperties) {
        this.workerProperties = workerProperties;
    }

    @Override
    public JsonNode execute(JsonNode payload) throws InterruptedException {
        int durationMs = DurationPayloadValidator.durationMs(TASK_TYPE, payload, workerProperties.getWorker().getMaxHandlerRuntimeMs());
        Thread.sleep(durationMs);
        return objectMapper.createObjectNode().put("sleptMs", durationMs);
    }
}
