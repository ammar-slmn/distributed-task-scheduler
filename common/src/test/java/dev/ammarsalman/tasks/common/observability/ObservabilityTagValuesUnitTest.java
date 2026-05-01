package dev.ammarsalman.tasks.common.observability;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ObservabilityTagValuesUnitTest {

    @Test
    void taskTypePreservesKnownResearchTaskTypes() {
        assertThat(ObservabilityTagValues.taskType("sleep")).isEqualTo("sleep");
        assertThat(ObservabilityTagValues.taskType("cpu_burn")).isEqualTo("cpu_burn");
        assertThat(ObservabilityTagValues.taskType("poison_fail")).isEqualTo("poison_fail");
    }

    @Test
    void taskTypeCollapsesUnknownValues() {
        assertThat(ObservabilityTagValues.taskType("ad-hoc-experiment-task")).isEqualTo("unknown");
        assertThat(ObservabilityTagValues.taskType(null)).isEqualTo("unknown");
    }
}
