package dev.ammarsalman.tasks.worker.lease;

import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class HybridLeaseManager {

    private final WorkerTaskRepository workerTaskRepository;
    private final WorkerProperties workerProperties;
    private final String workerIdentity;

    public HybridLeaseManager(
            WorkerTaskRepository workerTaskRepository,
            WorkerProperties workerProperties,
            String workerIdentity
    ) {
        this.workerTaskRepository = workerTaskRepository;
        this.workerProperties = workerProperties;
        this.workerIdentity = workerIdentity;
    }

    public Optional<WorkerTaskRecord> acquire(long taskId) {
        return workerTaskRepository.acquireForExecution(taskId, workerIdentity, workerProperties.getLeaseDurationSeconds());
    }

    public Optional<WorkerTaskRecord> renew(long taskId) {
        return workerTaskRepository.renewLease(taskId, workerIdentity, workerProperties.getLeaseDurationSeconds());
    }

    public String workerIdentity() {
        return workerIdentity;
    }
}
