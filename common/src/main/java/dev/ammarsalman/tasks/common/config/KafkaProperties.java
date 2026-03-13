package dev.ammarsalman.tasks.common.config;

public class KafkaProperties {

    private String bootstrapServers;
    private Integer producerRetries;
    private Integer readyTopicPartitions;
    private Integer eventsTopicPartitions;
    private Integer dlqTopicPartitions;
    private Short topicReplicationFactor;
    private String workerGroupId;
    private Integer maxPollRecords;
    private Integer maxPollIntervalMs;
    private String autoOffsetReset;

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public Integer getProducerRetries() {
        return producerRetries;
    }

    public void setProducerRetries(Integer producerRetries) {
        this.producerRetries = producerRetries;
    }

    public Integer getReadyTopicPartitions() {
        return readyTopicPartitions;
    }

    public void setReadyTopicPartitions(Integer readyTopicPartitions) {
        this.readyTopicPartitions = readyTopicPartitions;
    }

    public Integer getEventsTopicPartitions() {
        return eventsTopicPartitions;
    }

    public void setEventsTopicPartitions(Integer eventsTopicPartitions) {
        this.eventsTopicPartitions = eventsTopicPartitions;
    }

    public Integer getDlqTopicPartitions() {
        return dlqTopicPartitions;
    }

    public void setDlqTopicPartitions(Integer dlqTopicPartitions) {
        this.dlqTopicPartitions = dlqTopicPartitions;
    }

    public Short getTopicReplicationFactor() {
        return topicReplicationFactor;
    }

    public void setTopicReplicationFactor(Short topicReplicationFactor) {
        this.topicReplicationFactor = topicReplicationFactor;
    }

    public String getWorkerGroupId() {
        return workerGroupId;
    }

    public void setWorkerGroupId(String workerGroupId) {
        this.workerGroupId = workerGroupId;
    }

    public Integer getMaxPollRecords() {
        return maxPollRecords;
    }

    public void setMaxPollRecords(Integer maxPollRecords) {
        this.maxPollRecords = maxPollRecords;
    }

    public Integer getMaxPollIntervalMs() {
        return maxPollIntervalMs;
    }

    public void setMaxPollIntervalMs(Integer maxPollIntervalMs) {
        this.maxPollIntervalMs = maxPollIntervalMs;
    }

    public String getAutoOffsetReset() {
        return autoOffsetReset;
    }

    public void setAutoOffsetReset(String autoOffsetReset) {
        this.autoOffsetReset = autoOffsetReset;
    }
}
