package dev.ammarsalman.tasks.worker.handler;

import org.springframework.stereotype.Component;

@Component
public class NoOpTaskHandler implements TaskHandler {

    @Override
    public void handle(String payload) {
    }
}
