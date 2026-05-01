package dev.ammarsalman.tasks.scheduler.metrics;

import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class SchedulerBacklogMetrics {

    private final JdbcTemplate jdbcTemplate;

    public SchedulerBacklogMetrics(MeterRegistry meterRegistry, JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;

        Gauge.builder(MetricNames.TASKS_QUEUE_DEPTH, this, metrics -> metrics.countStatus(TaskStatus.QUEUED))
                .tag(MetricTags.STATUS, TaskStatus.QUEUED.name())
                .register(meterRegistry);
        Gauge.builder(MetricNames.TASKS_QUEUE_DEPTH, this, metrics -> metrics.countStatus(TaskStatus.RETRYING))
                .tag(MetricTags.STATUS, TaskStatus.RETRYING.name())
                .register(meterRegistry);
        Gauge.builder(MetricNames.TASKS_RUNNING_COUNT, this, metrics -> metrics.countStatus(TaskStatus.RUNNING))
                .register(meterRegistry);
    }

    private double countStatus(TaskStatus status) {
        Long count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM tasks WHERE status = ?", Long.class, status.name());
        return count == null ? 0.0 : count.doubleValue();
    }
}
