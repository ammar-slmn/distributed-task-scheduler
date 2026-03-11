package dev.ammarsalman.tasks.worker.handler;

@FunctionalInterface
public interface TaskHandler {

    void handle(String payload);
}
