package dev.ammarsalman.tasks.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;

final class DurationPayloadValidator {

    private DurationPayloadValidator() {
    }

    static int durationMs(String taskType, JsonNode payload, int maxHandlerRuntimeMs) {
        if (payload == null || !payload.has("durationMs")) {
            throw new InvalidTaskContractException(taskType + " payload.durationMs must be a positive integer");
        }

        JsonNode durationNode = payload.get("durationMs");
        if (!durationNode.isNumber() || !durationNode.isIntegralNumber() || !durationNode.canConvertToInt()) {
            throw new InvalidTaskContractException(taskType + " payload.durationMs must be a positive integer");
        }

        int durationMs = durationNode.intValue();
        if (durationMs <= 0) {
            throw new InvalidTaskContractException(taskType + " payload.durationMs must be positive");
        }

        if (durationMs >= maxHandlerRuntimeMs) {
            throw new InvalidTaskContractException(taskType + " payload.durationMs must be less than tasks.worker.max-handler-runtime-ms");
        }

        return durationMs;
    }
}
