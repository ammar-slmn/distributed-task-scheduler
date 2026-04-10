package dev.ammarsalman.tasks.worker.execution;

public enum WorkerRecordAction {
    PROCEED,
    ACK,
    REPLAY_DLQ_AND_ACK,
    NO_ACK
}
