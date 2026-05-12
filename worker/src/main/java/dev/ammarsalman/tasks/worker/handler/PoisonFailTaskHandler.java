package dev.ammarsalman.tasks.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.TaskTypes;
import org.springframework.stereotype.Component;

@Component
public class PoisonFailTaskHandler implements TaskHandler {

    public static final String TASK_TYPE = TaskTypes.POISON_FAIL;

    @Override
    public JsonNode execute(JsonNode payload) {
        throw new RuntimeException("poison_fail always fails");
    }
}
