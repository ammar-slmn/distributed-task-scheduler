package dev.ammarsalman.tasks.common;

public final class ConfigKeys {

    public static final String MODE = "MODE";
    public static final String LEASE_DURATION_SECONDS = "LEASE_DURATION_SECONDS";
    public static final String LEASE_RENEW_SECONDS = "LEASE_RENEW_SECONDS";
    public static final String REAPER_INTERVAL_SECONDS = "REAPER_INTERVAL_SECONDS";
    public static final String DISPATCH_TIMEOUT_SECONDS = "DISPATCH_TIMEOUT_SECONDS";
    public static final String MAX_RETRIES_DEFAULT = "MAX_RETRIES_DEFAULT";
    public static final String CLAIM_BATCH_SIZE = "CLAIM_BATCH_SIZE";
    public static final String KAFKA_MAX_POLL_INTERVAL_MS = "KAFKA_MAX_POLL_INTERVAL_MS";
    public static final String WORKER_MAX_HANDLER_RUNTIME_MS = "WORKER_MAX_HANDLER_RUNTIME_MS";
    public static final String RETRY_BACKOFF_BASE_MS = "RETRY_BACKOFF_BASE_MS";
    public static final String RETRY_BACKOFF_MULTIPLIER = "RETRY_BACKOFF_MULTIPLIER";
    public static final String RETRY_BACKOFF_MAX_MS = "RETRY_BACKOFF_MAX_MS";
    public static final String RETRY_BACKOFF_JITTER_ENABLED = "RETRY_BACKOFF_JITTER_ENABLED";

    private ConfigKeys() {
    }
}
