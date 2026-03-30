package dev.ammarsalman.tasks.api.controller;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionOutcome;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionResult;
import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.api.service.TaskCommandService;
import dev.ammarsalman.tasks.api.service.TaskConflictException;
import dev.ammarsalman.tasks.api.service.TaskIdempotencyConflictException;
import dev.ammarsalman.tasks.api.service.TaskNotFoundException;
import dev.ammarsalman.tasks.api.service.TaskQueryService;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;

@ExtendWith(MockitoExtension.class)
class TaskControllerUnitTest {

    @Mock
    private TaskCommandService taskCommandService;

    @Mock
    private TaskQueryService taskQueryService;

    private MockMvc mockMvc;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());

        LocalValidatorFactoryBean validator = new LocalValidatorFactoryBean();
        validator.afterPropertiesSet();

        TaskController taskController = new TaskController(taskCommandService, taskQueryService);
        mockMvc = MockMvcBuilders.standaloneSetup(taskController)
                .setControllerAdvice(new ApiExceptionHandler())
                .setValidator(validator)
                .setMessageConverters(new MappingJackson2HttpMessageConverter(objectMapper))
                .build();
    }

    @Test
    void submitTaskReturnsCreatedForNewTask() throws Exception {
        TaskView taskView = sampleTask(42L, "corr-created");
        when(taskCommandService.submit(any(SubmitTaskRequest.class), eq("corr-request")))
                .thenReturn(new TaskSubmissionResult(TaskSubmissionOutcome.CREATED, taskView));

        mockMvc.perform(post("/tasks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Correlation-Id", "corr-request")
                        .content("""
                                {
                                  "task_type": "sleep",
                                  "payload": {"durationMs": 5000}
                                }
                                """))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", "/tasks/42"))
                .andExpect(header().string("X-Correlation-Id", "corr-created"))
                .andExpect(jsonPath("$.id").value(42))
                .andExpect(jsonPath("$.status").value("QUEUED"))
                .andExpect(jsonPath("$.task_type").value("sleep"));
    }

    @Test
    void submitTaskReturnsOkForIdempotentReplay() throws Exception {
        TaskView taskView = sampleTask(42L, "corr-replay");
        when(taskCommandService.submit(any(SubmitTaskRequest.class), eq(null)))
                .thenReturn(new TaskSubmissionResult(TaskSubmissionOutcome.IDEMPOTENT_REPLAY, taskView));

        mockMvc.perform(post("/tasks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "task_type": "sleep",
                                  "payload": {"durationMs": 5000},
                                  "idempotency_key": "abc-123"
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Correlation-Id", "corr-replay"));
    }

    @Test
    void submitTaskRejectsInvalidPayload() throws Exception {
        mockMvc.perform(post("/tasks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "task_type": "",
                                  "payload": null
                                }
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));
    }

    @Test
    void submitTaskMapsIdempotencyConflict() throws Exception {
        when(taskCommandService.submit(any(SubmitTaskRequest.class), eq(null)))
                .thenThrow(new TaskIdempotencyConflictException("Idempotency mismatch"));

        mockMvc.perform(post("/tasks")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "task_type": "sleep",
                                  "payload": {"durationMs": 5000},
                                  "idempotency_key": "abc-123"
                                }
                                """))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("IDEMPOTENCY_MISMATCH"));
    }

    @Test
    void getTaskUsesTasksRouteContract() throws Exception {
        when(taskQueryService.getTask(42L)).thenReturn(sampleTask(42L, "corr-get"));

        mockMvc.perform(get("/tasks/42"))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Correlation-Id", "corr-get"))
                .andExpect(jsonPath("$.id").value(42))
                .andExpect(jsonPath("$.correlation_id").value("corr-get"));
    }

    @Test
    void oldApiVersionRouteIsNotExposed() throws Exception {
        mockMvc.perform(get("/api/v1/tasks/42"))
                .andExpect(status().isNotFound());
    }

    @Test
    void getTaskMapsNotFound() throws Exception {
        when(taskQueryService.getTask(99L)).thenThrow(new TaskNotFoundException("Task not found"));

        mockMvc.perform(get("/tasks/99"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("TASK_NOT_FOUND"));
    }

    @Test
    void cancelTaskMapsConflict() throws Exception {
        when(taskCommandService.cancel(42L)).thenThrow(new TaskConflictException("Task is actively running"));

        mockMvc.perform(delete("/tasks/42"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("TASK_CONFLICT"));
    }

    @Test
    void cancelTaskMapsNotFound() throws Exception {
        when(taskCommandService.cancel(42L)).thenThrow(new TaskNotFoundException("Task not found"));

        mockMvc.perform(delete("/tasks/42"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("TASK_NOT_FOUND"));
    }

    @Test
    void cancelTaskReturnsExistingRepresentation() throws Exception {
        TaskView taskView = sampleTask(42L, "corr-cancel");
        when(taskCommandService.cancel(42L)).thenReturn(taskView);

        mockMvc.perform(delete("/tasks/42"))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Correlation-Id", "corr-cancel"))
                .andExpect(jsonPath("$.id").value(42));
    }

    private TaskView sampleTask(long id, String correlationId) {
        Instant now = Instant.parse("2026-03-17T12:00:00Z");
        return new TaskView(
                id,
                TaskStatus.QUEUED,
                "sleep",
                objectMapper.createObjectNode().put("durationMs", 5000),
                null,
                0,
                5,
                now,
                null,
                null,
                null,
                "idem-123",
                correlationId,
                now,
                now,
                null,
                null);
    }
}
