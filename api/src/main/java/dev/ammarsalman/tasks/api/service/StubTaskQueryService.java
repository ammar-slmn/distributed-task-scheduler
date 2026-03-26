package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.dto.TaskView;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class StubTaskQueryService implements TaskQueryService {

    @Override
    public TaskView getTask(long taskId) {
        throw new ResponseStatusException(HttpStatus.NOT_IMPLEMENTED, "GET /tasks/{id} is not implemented in PR 1");
    }
}
