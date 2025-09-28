package org.kafka.resiliency.agent.core;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * 📊 Context information for AI agent decision making
 */
public class AgentContext {
    private final LocalDateTime timestamp;
    private final String eventType;
    private final Map<String, Object> monitoringData;
    private final Map<String, Object> circuitBreakerStates;
    private final int activeBrokers;
    private final Map<String, String> brokerHealth;
    private final Map<String, Object> metadata;

    private AgentContext(Builder builder) {
        this.timestamp = builder.timestamp;
        this.eventType = builder.eventType;
        this.monitoringData = builder.monitoringData;
        this.circuitBreakerStates = builder.circuitBreakerStates;
        this.activeBrokers = builder.activeBrokers;
        this.brokerHealth = builder.brokerHealth;
        this.metadata = builder.metadata;
    }

    public static Builder builder() {
        return new Builder();
    }

    // Getters
    public LocalDateTime getTimestamp() { return timestamp; }
    public String getEventType() { return eventType; }
    public Map<String, Object> getMonitoringData() { return monitoringData; }
    public Map<String, Object> getCircuitBreakerStates() { return circuitBreakerStates; }
    public int getActiveBrokers() { return activeBrokers; }
    public Map<String, String> getBrokerHealth() { return brokerHealth; }
    public Map<String, Object> getMetadata() { return metadata; }

    public static class Builder {
        private LocalDateTime timestamp;
        private String eventType;
        private Map<String, Object> monitoringData;
        private Map<String, Object> circuitBreakerStates;
        private int activeBrokers;
        private Map<String, String> brokerHealth;
        private Map<String, Object> metadata;

        public Builder timestamp(LocalDateTime timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder eventType(String eventType) {
            this.eventType = eventType;
            return this;
        }

        public Builder monitoringData(Map<String, Object> monitoringData) {
            this.monitoringData = monitoringData;
            return this;
        }

        public Builder circuitBreakerStates(Map<String, Object> circuitBreakerStates) {
            this.circuitBreakerStates = circuitBreakerStates;
            return this;
        }

        public Builder activeBrokers(int activeBrokers) {
            this.activeBrokers = activeBrokers;
            return this;
        }

        public Builder brokerHealth(Map<String, String> brokerHealth) {
            this.brokerHealth = brokerHealth;
            return this;
        }

        public Builder metadata(Map<String, Object> metadata) {
            this.metadata = metadata;
            return this;
        }

        public AgentContext build() {
            return new AgentContext(this);
        }
    }
}
