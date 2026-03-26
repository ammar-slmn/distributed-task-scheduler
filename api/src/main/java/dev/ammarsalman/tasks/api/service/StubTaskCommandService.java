package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionResult;
import dev.ammarsalman.tasks.api.dto.TaskView;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class StubTaskCommandService implements TaskCommandService {

    @Override
    public TaskSubmissionResult submit(SubmitTaskRequest request, String correlationId) {
        throw notImplemented("POST /tasks is not implemented in PR 1");
    }

    @Override
    public TaskView cancel(long taskId) {
        throw notImplemented("DELETE /tasks/{id} is not implemented in PR 1");
    }

    private ResponseStatusException notImplemented(String message) {
        return new ResponseStatusException(HttpStatus.NOT_IMPLEMENTED, message);
    }
}
