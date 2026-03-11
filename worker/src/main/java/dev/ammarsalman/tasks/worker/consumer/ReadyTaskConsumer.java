package dev.ammarsalman.tasks.worker.consumer;

import dev.ammarsalman.tasks.worker.config.WorkerProperties;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/internal/consumer")
public class ReadyTaskConsumer {

    private final WorkerProperties workerProperties;

    public ReadyTaskConsumer(WorkerProperties workerProperties) {
        this.workerProperties = workerProperties;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return Map.of(
                "service", "worker",
                "mode", workerProperties.getMode().name(),
                "kafkaBootstrapServers", workerProperties.getKafka().getBootstrapServers());
    }
}
