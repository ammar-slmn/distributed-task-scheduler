package dev.ammarsalman.tasks.worker.handler;

public class InvalidTaskContractException extends RuntimeException {

    public InvalidTaskContractException(String message) {
        super(message);
    }
}
