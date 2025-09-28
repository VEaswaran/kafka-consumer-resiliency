package org.kafka.resiliency.agent.core;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * 📨 Event that triggers AI agent processing
 */
public class AgentEvent {
    private final String type;
    private final String description;
    private final Severity severity;
    private final LocalDateTime timestamp;
    private final Map<String, Object> data;
    private final String source;

    public enum Severity {
        LOW, MEDIUM, HIGH, CRITICAL, INFO
    }

    private AgentEvent(Builder builder) {
        this.type = builder.type;
        this.description = builder.description;
        this.severity = builder.severity;
        this.timestamp = builder.timestamp != null ? builder.timestamp : LocalDateTime.now();
        this.data = builder.data;
        this.source = builder.source;
    }

    public static Builder builder() {
        return new Builder();
    }

    // Getters
    public String getType() { return type; }
    public String getDescription() { return description; }
    public Severity getSeverity() { return severity; }
    public LocalDateTime getTimestamp() { return timestamp; }
    public Map<String, Object> getData() { return data; }
    public String getSource() { return source; }

    public static class Builder {
        private String type;
        private String description;
        private Severity severity = Severity.MEDIUM;
        private LocalDateTime timestamp;
        private Map<String, Object> data;
        private String source;

        public Builder type(String type) {
            this.type = type;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder severity(Severity severity) {
            this.severity = severity;
            return this;
        }

        public Builder timestamp(LocalDateTime timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder data(Map<String, Object> data) {
            this.data = data;
            return this;
        }

        public Builder source(String source) {
            this.source = source;
            return this;
        }

        public AgentEvent build() {
            return new AgentEvent(this);
        }
    }
}
