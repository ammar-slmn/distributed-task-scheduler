package dev.ammarsalman.tasks.worker.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

public class WorkerRuntimeProperties {

    @NotNull
    @Positive
    private Integer maxHandlerRuntimeMs;

    @Valid
    private final SmokeProperties smoke = new SmokeProperties();

    public Integer getMaxHandlerRuntimeMs() {
        return maxHandlerRuntimeMs;
    }

    public void setMaxHandlerRuntimeMs(Integer maxHandlerRuntimeMs) {
        this.maxHandlerRuntimeMs = maxHandlerRuntimeMs;
    }

    public SmokeProperties getSmoke() {
        return smoke;
    }

    public static class SmokeProperties {

        private boolean enabled;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }
}
