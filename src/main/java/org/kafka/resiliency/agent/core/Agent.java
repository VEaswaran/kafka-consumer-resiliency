package org.kafka.resiliency.agent.core;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * 🤖 Core interface for AI agents that handle Kafka events
 */
public interface Agent {

    /**
     * Get the unique identifier for this agent
     */
    String getId();

    /**
     * Get human-readable name for this agent
     */
    String getName();

    /**
     * Check if this agent can handle the given event type
     */
    boolean canHandle(AgentEvent event);

    /**
     * Process an event and return a decision
     */
    AgentDecision processEvent(AgentEvent event, AgentContext context);

    /**
     * Check if the agent is healthy and operational
     */
    boolean isHealthy();

    /**
     * Get agent configuration and settings
     */
    Map<String, Object> getConfiguration();

    /**
     * Update agent configuration
     */
    void updateConfiguration(Map<String, Object> config);

    /**
     * Get agent statistics and metrics
     */
    AgentMetrics getMetrics();
}
