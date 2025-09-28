package org.kafka.resiliency.agent.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 🤖 Base implementation for AI agents with common functionality
 */
public abstract class BaseAgent implements Agent {

    protected final Logger logger = LoggerFactory.getLogger(getClass());
    protected final AgentMetrics metrics = new AgentMetrics();
    protected final Map<String, Object> configuration = new ConcurrentHashMap<>();
    protected volatile boolean healthy = true;

    protected BaseAgent() {
        initializeDefaultConfiguration();
    }

    @Override
    public AgentMetrics getMetrics() {
        return metrics;
    }

    @Override
    public boolean isHealthy() {
        return healthy;
    }

    @Override
    public Map<String, Object> getConfiguration() {
        return new HashMap<>(configuration);
    }

    @Override
    public void updateConfiguration(Map<String, Object> config) {
        this.configuration.putAll(config);
        onConfigurationUpdate(config);
    }

    @Override
    public AgentDecision processEvent(AgentEvent event, AgentContext context) {
        long startTime = System.currentTimeMillis();

        try {
            metrics.recordEventProcessed();

            if (!canHandle(event)) {
                return null;
            }

            AgentDecision decision = processEventInternal(event, context);

            if (decision != null) {
                metrics.recordDecisionGenerated();
                metrics.updateAverageConfidence(decision.getConfidence());
            }

            return decision;

        } catch (Exception e) {
            logger.error("❌ Error processing event in agent {}: {}", getId(), e.getMessage(), e);
            healthy = false;
            return null;
        } finally {
            long processingTime = System.currentTimeMillis() - startTime;
            metrics.updateProcessingTime(processingTime);
        }
    }

    /**
     * Template method for agents to implement their specific event processing logic
     */
    protected abstract AgentDecision processEventInternal(AgentEvent event, AgentContext context);

    /**
     * Get the event types this agent can handle
     */
    protected abstract Set<String> getSupportedEventTypes();

    /**
     * Initialize default configuration for this agent
     */
    protected abstract void initializeDefaultConfiguration();

    /**
     * Called when configuration is updated
     */
    protected void onConfigurationUpdate(Map<String, Object> config) {
        // Override if needed
    }

    @Override
    public boolean canHandle(AgentEvent event) {
        return getSupportedEventTypes().contains(event.getType()) ||
               getSupportedEventTypes().contains("*");
    }

    /**
     * Create a decision builder with common fields pre-populated
     */
    protected AgentDecision.Builder createDecision() {
        return AgentDecision.builder()
            .agentId(getId())
            .timestamp(java.time.LocalDateTime.now());
    }

    /**
     * Helper to check if configuration value exists and is enabled
     */
    protected boolean isConfigurationEnabled(String key, boolean defaultValue) {
        Object value = configuration.get(key);
        if (value instanceof Boolean) {
            return (Boolean) value;
        }
        if (value instanceof String) {
            return Boolean.parseBoolean((String) value);
        }
        return defaultValue;
    }

    /**
     * Helper to get configuration value with default
     */
    @SuppressWarnings("unchecked")
    protected <T> T getConfigurationValue(String key, T defaultValue) {
        Object value = configuration.get(key);
        if (value != null && defaultValue.getClass().isInstance(value)) {
            return (T) value;
        }
        return defaultValue;
    }
}
