package dev.ammarsalman.tasks.api.metrics;

import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import dev.ammarsalman.tasks.common.observability.ObservabilityTagValues;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
public class ApiMetrics {

    private final MeterRegistry meterRegistry;

    public ApiMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordTaskSubmitted(StoredTaskRecord task) {
        meterRegistry.counter(
                MetricNames.TASKS_SUBMITTED_TOTAL,
                MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType())).increment();
    }

    public void recordTaskCompleted(StoredTaskRecord task, String outcome) {
        meterRegistry.counter(
                MetricNames.TASKS_COMPLETED_TOTAL,
                MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()),
                MetricTags.OUTCOME, outcome).increment();
        recordEndToEndLatency(task, outcome);
    }

    public void recordReadyPublishSuccess() {
        meterRegistry.counter(MetricNames.API_READY_PUBLISHED_TOTAL).increment();
    }

    public void recordReadyPublishFailure() {
        meterRegistry.counter(MetricNames.API_READY_PUBLISH_FAILED_TOTAL).increment();
    }

    private void recordEndToEndLatency(StoredTaskRecord task, String outcome) {
        if (task.createdAt() == null || task.finishedAt() == null) {
            return;
        }

        long latencyMs = Duration.between(task.createdAt(), task.finishedAt()).toMillis();
        if (latencyMs < 0) {
            return;
        }

        DistributionSummary.builder(MetricNames.TASK_END_TO_END_LATENCY_MS)
                .tag(MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()))
                .tag(MetricTags.OUTCOME, outcome)
                .register(meterRegistry)
                .record(latencyMs);
    }
}
