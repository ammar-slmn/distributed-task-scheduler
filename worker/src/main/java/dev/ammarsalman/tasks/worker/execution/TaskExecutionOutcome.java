package dev.ammarsalman.tasks.worker.execution;

import com.fasterxml.jackson.databind.JsonNode;

public record TaskExecutionOutcome(Kind kind, JsonNode result, String lastError) {

    static final String HANDLER_RUNTIME_EXCEEDED = "task execution exceeded tasks.worker.max-handler-runtime-ms";

    public enum Kind {
        SUCCESS,
        INVALID_CONTRACT,
        RETRYABLE_FAILURE,
        LEASE_LOST
    }

    static TaskExecutionOutcome success(JsonNode result) {
        return new TaskExecutionOutcome(Kind.SUCCESS, result, null);
    }

    static TaskExecutionOutcome invalidContract(String lastError) {
        return new TaskExecutionOutcome(Kind.INVALID_CONTRACT, null, lastError);
    }

    static TaskExecutionOutcome retryableFailure(String lastError) {
        return new TaskExecutionOutcome(Kind.RETRYABLE_FAILURE, null, lastError);
    }

    static TaskExecutionOutcome leaseLost() {
        return new TaskExecutionOutcome(Kind.LEASE_LOST, null, null);
    }
}
