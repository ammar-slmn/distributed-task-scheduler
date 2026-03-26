package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.dto.TaskView;

public interface TaskQueryService {

    TaskView getTask(long taskId);
}
