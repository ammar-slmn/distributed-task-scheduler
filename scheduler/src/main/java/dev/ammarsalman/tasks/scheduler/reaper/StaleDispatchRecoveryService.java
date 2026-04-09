package dev.ammarsalman.tasks.scheduler.reaper;

import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoveryRepository;
import dev.ammarsalman.tasks.scheduler.repository.StaleDispatchRecoverableTaskRecord;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class StaleDispatchRecoveryService {

    private static final Logger LOGGER = LoggerFactory.getLogger(StaleDispatchRecoveryService.class);

    private final ReaperRecoveryRepository repository;
    private final SchedulerReadyTaskPublisher readyTaskPublisher;
    private final SchedulerProperties schedulerProperties;
    private final Clock clock;

    public StaleDispatchRecoveryService(
            ReaperRecoveryRepository repository,
            SchedulerReadyTaskPublisher readyTaskPublisher,
            SchedulerProperties schedulerProperties,
            Clock clock) {
        this.repository = repository;
        this.readyTaskPublisher = readyTaskPublisher;
        this.schedulerProperties = schedulerProperties;
        this.clock = clock;
    }

    public int recoverStaleDispatches() {
        int recoveredCount = 0;

        while (true) {
            Instant cutoff = clock.instant().minusSeconds(schedulerProperties.getDispatchTimeoutSeconds());
            List<StaleDispatchRecoverableTaskRecord> candidates = repository.findStaleDispatchCandidates(schedulerProperties.getClaimBatchSize(), cutoff);
            if (candidates.isEmpty()) {
                return recoveredCount;
            }

            for (StaleDispatchRecoverableTaskRecord candidate : candidates) {
                Optional<StaleDispatchRecoverableTaskRecord> refreshedTask = repository.refreshStaleDispatch(candidate.id(), cutoff);
                if (refreshedTask.isEmpty()) {
                    LOGGER.info("Stale-dispatch recovery lost authority for taskId={}", candidate.id());
                    continue;
                }

                readyTaskPublisher.publish(new ReadyTaskMessage(
                        refreshedTask.get().id(),
                        refreshedTask.get().taskType(),
                        refreshedTask.get().correlationId(),
                        clock.instant()));
                recoveredCount += 1;
            }
        }
    }
}
