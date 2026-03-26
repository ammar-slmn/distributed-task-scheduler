package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionResult;
import dev.ammarsalman.tasks.api.dto.TaskView;

public interface TaskCommandService {

    TaskSubmissionResult submit(SubmitTaskRequest request, String correlationId);

    TaskView cancel(long taskId);
}
