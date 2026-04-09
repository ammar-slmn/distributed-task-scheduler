package dev.ammarsalman.tasks.worker.handler;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.junit.jupiter.api.Test;

class PoisonFailTaskHandlerUnitTest {

    @Test
    void alwaysFailsDeterministically() {
        PoisonFailTaskHandler handler = new PoisonFailTaskHandler();

        assertThatThrownBy(() -> handler.execute(JsonNodeFactory.instance.objectNode()))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("poison_fail always fails");
    }
}
