package dev.ammarsalman.tasks.api.controller;

import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionOutcome;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionResult;
import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.api.service.TaskCommandService;
import dev.ammarsalman.tasks.api.service.TaskQueryService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.net.URI;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Validated
@RestController
@RequestMapping("/tasks")
public class TaskController {

    private static final String CORRELATION_ID_HEADER = "X-Correlation-Id";

    private final TaskCommandService taskCommandService;
    private final TaskQueryService taskQueryService;

    public TaskController(TaskCommandService taskCommandService, TaskQueryService taskQueryService) {
        this.taskCommandService = taskCommandService;
        this.taskQueryService = taskQueryService;
    }

    @PostMapping
    public ResponseEntity<TaskView> submitTask(@RequestHeader(name = CORRELATION_ID_HEADER, required = false) @Size(max = 255) String correlationId, @Valid @RequestBody SubmitTaskRequest request) {
        TaskSubmissionResult result = taskCommandService.submit(request, correlationId);

        return submissionResponse(result);
    }

    @GetMapping("/{taskId}")
    public ResponseEntity<TaskView> getTask(@PathVariable @Positive long taskId) {
        TaskView task = taskQueryService.getTask(taskId);

        return ResponseEntity.ok()
                .header(CORRELATION_ID_HEADER, task.correlationId())
                .body(task);
    }

    @DeleteMapping("/{taskId}")
    public ResponseEntity<TaskView> cancelTask(@PathVariable @Positive long taskId) {
        TaskView task = taskCommandService.cancel(taskId);
        return ResponseEntity.ok()
                .header(CORRELATION_ID_HEADER, task.correlationId())
                .body(task);
    }

    private ResponseEntity<TaskView> submissionResponse(TaskSubmissionResult result) {
        ResponseEntity.BodyBuilder responseBuilder = result.outcome() == TaskSubmissionOutcome.CREATED
                ? ResponseEntity.created(URI.create("/tasks/" + result.task().id()))
                : ResponseEntity.ok();

        return responseBuilder
                .header(CORRELATION_ID_HEADER, result.task().correlationId())
                .body(result.task());
    }
}
