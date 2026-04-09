package dev.ammarsalman.tasks.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;

@FunctionalInterface
public interface TaskHandler {

    JsonNode execute(JsonNode payload) throws Exception;
}
