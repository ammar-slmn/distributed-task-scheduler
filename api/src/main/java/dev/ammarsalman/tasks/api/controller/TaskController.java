package dev.ammarsalman.tasks.api.controller;

import dev.ammarsalman.tasks.api.config.ApiProperties;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/tasks")
public class TaskController {

    private final ApiProperties apiProperties;

    public TaskController(ApiProperties apiProperties) {
        this.apiProperties = apiProperties;
    }

    @GetMapping("/ping")
    public Map<String, Object> ping() {
        return Map.of(
                "service", "api",
                "status", "ok",
                "mode", apiProperties.getMode().name(),
                "kafkaBootstrapServers", apiProperties.getKafka().getBootstrapServers(),
                "databaseHost", apiProperties.getDatabase().getHost());
    }
}
