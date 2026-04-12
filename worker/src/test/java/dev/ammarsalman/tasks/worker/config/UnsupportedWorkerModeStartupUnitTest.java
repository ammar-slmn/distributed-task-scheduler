package dev.ammarsalman.tasks.worker.config;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ammarsalman.tasks.worker.WorkerApplication;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;

class UnsupportedWorkerModeStartupUnitTest {

    @Test
    void failsWithExplicitUnsupportedModeMessageBeforeOtherApplicationPlaceholdersWhenModeEnvVarIsKafkaOnlyB2() {
        assertUnsupportedModeFailure("MODE=KAFKA_ONLY_B2");
    }

    @Test
    void failsWithExplicitUnsupportedModeMessageBeforeOtherApplicationPlaceholdersWhenTasksModePropertyIsKafkaOnlyB2() {
        assertUnsupportedModeFailure("tasks.mode=KAFKA_ONLY_B2");
    }

    private void assertUnsupportedModeFailure(String modeProperty) {
        assertThatThrownBy(() -> new SpringApplicationBuilder(WorkerApplication.class)
                        .web(WebApplicationType.NONE)
                        .properties(
                                "spring.main.banner-mode=off",
                                modeProperty)
                        .run())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(WorkerUnsupportedModeEnvironmentPostProcessor.UNSUPPORTED_B2_MESSAGE)
                .hasMessageNotContaining("Could not resolve placeholder 'DB_HOST'")
                .hasMessageNotContaining("Could not resolve placeholder 'KAFKA_BOOTSTRAP_SERVERS'")
                .hasMessageNotContaining("Could not resolve placeholder 'LEASE_DURATION_SECONDS'");
    }
}
