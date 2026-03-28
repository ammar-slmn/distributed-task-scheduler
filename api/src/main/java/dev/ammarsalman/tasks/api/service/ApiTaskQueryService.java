package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import org.springframework.stereotype.Service;

@Service
public class ApiTaskQueryService implements TaskQueryService {

    private final TaskRecordRepository taskRecordRepository;
    private final TaskViewMapper taskViewMapper;

    public ApiTaskQueryService(TaskRecordRepository taskRecordRepository, TaskViewMapper taskViewMapper) {
        this.taskRecordRepository = taskRecordRepository;
        this.taskViewMapper = taskViewMapper;
    }

    @Override
    public TaskView getTask(long taskId) {
        return taskRecordRepository.findById(taskId)
                .map(taskViewMapper::toTaskView)
                .orElseThrow(() -> new TaskNotFoundException("Task %d was not found".formatted(taskId)));
    }
}
