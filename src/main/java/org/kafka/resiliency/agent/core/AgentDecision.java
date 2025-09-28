package org.kafka.resiliency.agent.core;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * 🎯 Decision made by an AI agent with executable action
 */
public class AgentDecision {
    private final String action;
    private final String description;
    private final Priority priority;
    private final LocalDateTime timestamp;
    private final String agentId;
    private final Map<String, Object> parameters;
    private final Runnable execution;
    private final double confidence;

    public enum Priority {
        LOW, MEDIUM, HIGH, CRITICAL
    }

    private AgentDecision(Builder builder) {
        this.action = builder.action;
        this.description = builder.description;
        this.priority = builder.priority;
        this.timestamp = builder.timestamp != null ? builder.timestamp : LocalDateTime.now();
        this.agentId = builder.agentId;
        this.parameters = builder.parameters;
        this.execution = builder.execution;
        this.confidence = builder.confidence;
    }

    public static Builder builder() {
        return new Builder();
    }

    public void execute() {
        if (execution != null) {
            execution.run();
        }
    }

    // Getters
    public String getAction() { return action; }
    public String getDescription() { return description; }
    public Priority getPriority() { return priority; }
    public LocalDateTime getTimestamp() { return timestamp; }
    public String getAgentId() { return agentId; }
    public Map<String, Object> getParameters() { return parameters; }
    public double getConfidence() { return confidence; }

    public static class Builder {
        private String action;
        private String description;
        private Priority priority = Priority.MEDIUM;
        private LocalDateTime timestamp;
        private String agentId;
        private Map<String, Object> parameters;
        private Runnable execution;
        private double confidence = 0.8;

        public Builder action(String action) {
            this.action = action;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder priority(Priority priority) {
            this.priority = priority;
            return this;
        }

        public Builder timestamp(LocalDateTime timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder agentId(String agentId) {
            this.agentId = agentId;
            return this;
        }

        public Builder parameters(Map<String, Object> parameters) {
            this.parameters = parameters;
            return this;
        }

        public Builder execution(Runnable execution) {
            this.execution = execution;
            return this;
        }

        public Builder confidence(double confidence) {
            this.confidence = confidence;
            return this;
        }

        public AgentDecision build() {
            return new AgentDecision(this);
        }
    }
}
