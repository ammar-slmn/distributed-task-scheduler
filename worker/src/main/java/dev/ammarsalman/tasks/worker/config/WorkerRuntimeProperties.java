package dev.ammarsalman.tasks.worker.config;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

public class WorkerRuntimeProperties {

    @NotNull
    @Positive
    private Integer maxHandlerRuntimeMs;

    public Integer getMaxHandlerRuntimeMs() {
        return maxHandlerRuntimeMs;
    }

    public void setMaxHandlerRuntimeMs(Integer maxHandlerRuntimeMs) {
        this.maxHandlerRuntimeMs = maxHandlerRuntimeMs;
    }
}
