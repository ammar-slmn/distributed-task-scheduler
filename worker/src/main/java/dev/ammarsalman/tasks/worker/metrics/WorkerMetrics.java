package dev.ammarsalman.tasks.worker.metrics;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import dev.ammarsalman.tasks.common.observability.ObservabilityTagValues;
import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.execution.TaskExecutionOutcome;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
public class WorkerMetrics {

    private final MeterRegistry meterRegistry;
    private final WorkerProperties workerProperties;

    public WorkerMetrics(MeterRegistry meterRegistry, WorkerProperties workerProperties) {
        this.meterRegistry = meterRegistry;
        this.workerProperties = workerProperties;
    }

    public void recordLeaseAcquireMiss() {
        meterRegistry.counter(MetricNames.WORKER_LEASE_ACQUIRE_MISS_TOTAL).increment();
    }

    public void recordExecution(WorkerTaskRecord task, Duration duration, TaskExecutionOutcome outcome) {
        String outcomeValue = ObservabilityTagValues.normalise(outcome.kind().name());
        DistributionSummary.builder(MetricNames.WORKER_EXECUTION_DURATION_MS)
                .tag(MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()))
                .tag(MetricTags.OUTCOME, outcomeValue)
                .register(meterRegistry)
                .record(duration.toMillis());
        meterRegistry.counter(
                MetricNames.WORKER_EXECUTION_ATTEMPTS_TOTAL,
                MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()),
                MetricTags.OUTCOME, outcomeValue).increment();
    }

    public void recordExecutionInterrupted(WorkerTaskRecord task, Duration duration) {
        DistributionSummary.builder(MetricNames.WORKER_EXECUTION_DURATION_MS)
                .tag(MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()))
                .tag(MetricTags.OUTCOME, "interrupted")
                .register(meterRegistry)
                .record(duration.toMillis());
        meterRegistry.counter(
                MetricNames.WORKER_EXECUTION_ATTEMPTS_TOTAL,
                MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()),
                MetricTags.OUTCOME, "interrupted").increment();
    }

    public void recordGuardedFinaliseMiss() {
        meterRegistry.counter(
                MetricNames.WORKER_FINALIZE_GUARD_MISS_TOTAL).increment();
    }

    public void recordDlqPublishSuccess(DeadReason deadReason) {
        meterRegistry.counter(
                MetricNames.TASKS_DLQ_PUBLISHED_TOTAL,
                MetricTags.DEAD_REASON, deadReasonValue(deadReason)).increment();
    }

    public void recordRetryScheduled(WorkerTaskRecord task, String reason) {
        meterRegistry.counter(
                MetricNames.TASKS_RETRY_SCHEDULED_TOTAL,
                MetricTags.REASON, ObservabilityTagValues.normalise(reason)).increment();
    }

    public void recordTaskDead(WorkerTaskRecord task) {
        meterRegistry.counter(
                MetricNames.TASKS_DEAD_TOTAL,
                MetricTags.DEAD_REASON, deadReasonValue(task.deadReason())).increment();
    }

    public void recordTaskCompleted(WorkerTaskRecord task, String outcome) {
        String outcomeValue = ObservabilityTagValues.normalise(outcome);
        meterRegistry.counter(
                MetricNames.TASKS_COMPLETED_TOTAL,
                MetricTags.TASK_TYPE, ObservabilityTagValues.taskType(task.taskType()),
                MetricTags.OUTCOME, outcomeValue).increment();
        recordEndToEndLatency(task, outcomeValue);
    }

    public String mode() {
        return workerProperties.getMode().name();
    }

    public String experimentRunId() {
        return workerProperties.getObservability().getExperimentRunId();
    }

    private String deadReasonValue(DeadReason deadReason) {
        return ObservabilityTagValues.normalise(deadReason == null ? null : deadReason.name());
    }

    private void recordEndToEndLatency(WorkerTaskRecord task, String outcome) {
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
