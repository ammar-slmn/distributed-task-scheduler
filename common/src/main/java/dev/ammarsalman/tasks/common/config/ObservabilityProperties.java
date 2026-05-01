package dev.ammarsalman.tasks.common.config;

public class ObservabilityProperties {

    private String experimentRunId = "local";

    private boolean tagExperimentRunId;

    public String getExperimentRunId() {
        return experimentRunId;
    }

    public void setExperimentRunId(String experimentRunId) {
        this.experimentRunId = experimentRunId;
    }

    public boolean isTagExperimentRunId() {
        return tagExperimentRunId;
    }

    public void setTagExperimentRunId(boolean tagExperimentRunId) {
        this.tagExperimentRunId = tagExperimentRunId;
    }
}
