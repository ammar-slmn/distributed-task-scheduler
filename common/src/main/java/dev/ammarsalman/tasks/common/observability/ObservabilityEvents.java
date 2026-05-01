package dev.ammarsalman.tasks.common.observability;

public final class ObservabilityEvents {

    public static final String TASK_ACK_ATTEMPTED = "TASK_ACK_ATTEMPTED";
    public static final String TASK_CLAIMED = "TASK_CLAIMED";
    public static final String TASK_DLQ_PUBLISHED = "TASK_DLQ_PUBLISHED";
    public static final String TASK_DLQ_PUBLISH_FAILED = "TASK_DLQ_PUBLISH_FAILED";
    public static final String TASK_EXECUTION_FAILED = "TASK_EXECUTION_FAILED";
    public static final String TASK_EXECUTION_STARTED = "TASK_EXECUTION_STARTED";
    public static final String TASK_EXECUTION_SUCCEEDED = "TASK_EXECUTION_SUCCEEDED";
    public static final String TASK_FINALIZE_GUARD_MISS = "TASK_FINALIZE_GUARD_MISS";
    public static final String TASK_LEASE_ACQUIRED = "TASK_LEASE_ACQUIRED";
    public static final String TASK_LEASE_MISS = "TASK_LEASE_MISS";
    public static final String TASK_LEASE_RENEW_MISS = "TASK_LEASE_RENEW_MISS";
    public static final String TASK_NO_ACK = "TASK_NO_ACK";
    public static final String TASK_READY_PUBLISHED = "TASK_READY_PUBLISHED";
    public static final String TASK_READY_PUBLISH_FAILED = "TASK_READY_PUBLISH_FAILED";
    public static final String TASK_REAPER_DEAD = "TASK_REAPER_DEAD";
    public static final String TASK_REAPER_RECOVERED = "TASK_REAPER_RECOVERED";
    public static final String TASK_RECORD_CONSUMED = "TASK_RECORD_CONSUMED";
    public static final String TASK_SUBMIT_IDEMPOTENCY_CONFLICT = "TASK_SUBMIT_IDEMPOTENCY_CONFLICT";
    public static final String TASK_SUBMIT_IDEMPOTENT_REPLAY = "TASK_SUBMIT_IDEMPOTENT_REPLAY";
    public static final String TASK_SUBMIT_PERSISTED = "TASK_SUBMIT_PERSISTED";
    public static final String TASK_SUBMIT_PUBLISH_FAILED = "TASK_SUBMIT_PUBLISH_FAILED";
    public static final String TASK_SUBMIT_RECEIVED = "TASK_SUBMIT_RECEIVED";
    public static final String TASK_CANCELLED = "TASK_CANCELLED";
    public static final String TASK_CANCEL_PUBLISH_FAILED = "TASK_CANCEL_PUBLISH_FAILED";

    private ObservabilityEvents() {
    }
}
