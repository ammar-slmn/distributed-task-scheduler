package dev.ammarsalman.tasks.api.service;

public class TaskIdempotencyConflictException extends TaskConflictException {

    public TaskIdempotencyConflictException(String message) {
        super(message);
    }
}
