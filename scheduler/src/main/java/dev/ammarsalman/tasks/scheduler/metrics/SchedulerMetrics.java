package dev.ammarsalman.tasks.scheduler.metrics;

import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import dev.ammarsalman.tasks.common.observability.ObservabilityTagValues;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoverableTaskRecord;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
public class SchedulerMetrics {

    private final MeterRegistry meterRegistry;

    public SchedulerMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordClaimed(int count) {
        if (count > 0) {
            meterRegistry.counter(MetricNames.SCHEDULER_CLAIMED_TOTAL).increment(count);
        }
    }

    public void recordReadyPublishSuccess() {
        meterRegistry.counter(MetricNames.SCHEDULER_READY_PUBLISHED_TOTAL).increment();
    }

    public void recordReadyPublishFailure() {
        meterRegistry.counter(MetricNames.SCHEDULER_READY_PUBLISH_FAILED_TOTAL).increment();
    }

    public void recordStaleDispatchRecovered() {
        meterRegistry.counter(MetricNames.SCHEDULER_STALE_DISPATCH_RECOVERED_TOTAL).increment();
    }

    public void recordReaperRecovered(String reason) {
        meterRegistry.counter(
                MetricNames.REAPER_RECOVERED_TOTAL,
                MetricTags.REASON, ObservabilityTagValues.normalise(reason)).increment();
    }

    public void recordRetryScheduled(String reason) {
        meterRegistry.counter(
                MetricNames.TASKS_RETRY_SCHEDULED_TOTAL,
                MetricTags.REASON, ObservabilityTagValues.normalise(reason)).increment();
    }

    public void recordTaskDead(String deadReason) {
        meterRegistry.counter(
                MetricNames.TASKS_DEAD_TOTAL,
                MetricTags.DEAD_REASON, ObservabilityTagValues.normalise(deadReason)).increment();
    }

    public void recordReaperDead(String reason) {
        recordTaskDead(reason);
    }

    public void recordDlqPublished(String deadReason) {
        meterRegistry.counter(
                MetricNames.TASKS_DLQ_PUBLISHED_TOTAL,
                MetricTags.DEAD_REASON, ObservabilityTagValues.normalise(deadReason)).increment();
    }

    public void recordTaskCompleted(ReaperRecoverableTaskRecord task, String outcome) {
        String outcomeValue = ObservabilityTagValues.normalise(outcome);
        meterRegistry.counter(
                MetricNames.TASKS_COMPLETED_TOTAL,
                MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()),
                MetricTags.OUTCOME, outcomeValue).increment();
        if (task.createdAt() == null || task.finishedAt() == null) {
            return;
        }

        long latencyMs = Duration.between(task.createdAt(), task.finishedAt()).toMillis();
        if (latencyMs >= 0) {
            DistributionSummary.builder(MetricNames.TASK_END_TO_END_LATENCY_MS)
                    .tag(MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()))
                    .tag(MetricTags.OUTCOME, outcomeValue)
                    .register(meterRegistry)
                    .record(latencyMs);
        }
    }

    public void recordReaperDlqSuccess(String reason) {
        recordDlqPublished(reason);
    }

    public void recordRecoveryLatency(Duration duration, String reason) {
        if (!duration.isNegative()) {
            DistributionSummary.builder(MetricNames.REAPER_RECOVERY_LATENCY_MS)
                    .tag(MetricTags.REASON, ObservabilityTagValues.normalise(reason))
                    .register(meterRegistry)
                    .record(duration.toMillis());
        }
    }

}
