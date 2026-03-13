package dev.ammarsalman.tasks.common.kafka;

public final class KafkaConventions {

    public static final String PRODUCER_ACKS_ALL = "all";
    public static final String DEFAULT_WORKER_GROUP_ID = "dts-worker";
    public static final String AUTO_OFFSET_RESET_EARLIEST = "earliest";
    public static final String TRUSTED_MESSAGE_PACKAGE = "dev.ammarsalman.tasks.common.message";

    private KafkaConventions() {
    }
}
