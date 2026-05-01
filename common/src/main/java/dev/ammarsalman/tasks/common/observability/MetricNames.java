package dev.ammarsalman.tasks.common.observability;

public final class MetricNames {

    public static final String TASKS_SUBMITTED_TOTAL = "tasks_submitted_total";
    public static final String TASKS_COMPLETED_TOTAL = "tasks_completed_total";
    public static final String TASK_END_TO_END_LATENCY_MS = "task_end_to_end_latency_ms";
    public static final String TASKS_QUEUE_DEPTH = "tasks_queue_depth";
    public static final String TASKS_RUNNING_COUNT = "tasks_running_count";
    public static final String WORKER_EXECUTION_DURATION_MS = "worker_execution_duration_ms";
    public static final String WORKER_EXECUTION_ATTEMPTS_TOTAL = "worker_execution_attempts_total";
    public static final String WORKER_FINALIZE_GUARD_MISS_TOTAL = "worker_finalize_guard_miss_total";
    public static final String WORKER_LEASE_ACQUIRE_MISS_TOTAL = "worker_lease_acquire_miss_total";
    public static final String TASKS_RETRY_SCHEDULED_TOTAL = "tasks_retry_scheduled_total";
    public static final String TASKS_DEAD_TOTAL = "tasks_dead_total";
    public static final String TASKS_DLQ_PUBLISHED_TOTAL = "tasks_dlq_published_total";
    public static final String REAPER_RECOVERED_TOTAL = "reaper_recovered_total";
    public static final String REAPER_RECOVERY_LATENCY_MS = "reaper_recovery_latency_ms";
    public static final String SCHEDULER_CLAIMED_TOTAL = "scheduler_claimed_total";
    public static final String SCHEDULER_READY_PUBLISHED_TOTAL = "scheduler_ready_published_total";
    public static final String SCHEDULER_READY_PUBLISH_FAILED_TOTAL = "scheduler_ready_publish_failed_total";
    public static final String SCHEDULER_STALE_DISPATCH_RECOVERED_TOTAL = "scheduler_stale_dispatch_recovered_total";
    public static final String API_READY_PUBLISHED_TOTAL = "api_ready_published_total";
    public static final String API_READY_PUBLISH_FAILED_TOTAL = "api_ready_publish_failed_total";

    private MetricNames() {
    }
}
