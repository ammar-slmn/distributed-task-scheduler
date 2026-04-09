package dev.ammarsalman.tasks.common;

public enum DeadReason {
    HANDLER_FAILURE,
    MAX_RETRIES_EXCEEDED,
    LEASE_EXPIRED_MAX_RETRIES,
    MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE,
    CANCELLED,
    UNKNOWN
}
