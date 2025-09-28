package org.kafka.resiliency.agent.impl;

import org.kafka.resiliency.agent.core.AgentContext;
import org.kafka.resiliency.agent.core.AgentDecision;
import org.kafka.resiliency.agent.core.AgentEvent;
import org.kafka.resiliency.agent.core.BaseAgent;
import org.kafka.resiliency.monitoring.KafkaMonitoringService;

import java.util.Map;
import java.util.Set;

/**
 * 🚀 AI Agent for intelligent performance optimization
 *
 * Capabilities:
 * - Analyzes consumer lag patterns
 * - Recommends scaling actions
 * - Optimizes throughput based on historical data
 * - Detects performance anomalies
 */
public class PerformanceOptimizationAgent extends BaseAgent {

    private final KafkaMonitoringService monitoringService;

    public PerformanceOptimizationAgent(KafkaMonitoringService monitoringService) {
        this.monitoringService = monitoringService;
        logger.info("🚀 Performance Optimization Agent initialized");
    }

    @Override
    public String getId() {
        return "performance-optimizer";
    }

    @Override
    public String getName() {
        return "Performance Optimization Agent";
    }

    @Override
    protected Set<String> getSupportedEventTypes() {
        return Set.of(
            "HIGH_CONSUMER_LAG",
            "LOW_THROUGHPUT",
            "PERFORMANCE_DEGRADATION",
            "SYSTEM_HEALTH_CHECK",
            "SCALING_RECOMMENDATION"
        );
    }

    @Override
    protected void initializeDefaultConfiguration() {
        configuration.put("lag_threshold", 1000L);
        configuration.put("throughput_threshold", 100.0);
        configuration.put("scaling_enabled", true);
        configuration.put("auto_optimization", true);
        configuration.put("confidence_threshold", 0.7);
    }

    @Override
    protected AgentDecision processEventInternal(AgentEvent event, AgentContext context) {
        logger.debug("🔍 Performance agent analyzing event: {}", event.getType());

        switch (event.getType()) {
            case "HIGH_CONSUMER_LAG":
                return handleHighConsumerLag(event, context);
            case "LOW_THROUGHPUT":
                return handleLowThroughput(event, context);
            case "PERFORMANCE_DEGRADATION":
                return handlePerformanceDegradation(event, context);
            case "SYSTEM_HEALTH_CHECK":
                return performHealthOptimization(event, context);
            default:
                return null;
        }
    }

    private AgentDecision handleHighConsumerLag(AgentEvent event, AgentContext context) {
        Map<String, Object> monitoringData = context.getMonitoringData();

        if (monitoringData == null || !monitoringData.containsKey("consumerLag")) {
            return null;
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> lagData = (Map<String, Object>) monitoringData.get("consumerLag");

        // Analyze lag pattern and recommend action
        long maxLag = extractMaxLag(lagData);
        long lagThreshold = getConfigurationValue("lag_threshold", 1000L);

        if (maxLag > lagThreshold * 2) {
            // Critical lag - recommend immediate scaling
            return createDecision()
                .action("SCALE_CONSUMERS")
                .description(String.format("Critical consumer lag detected: %d. Scaling up consumers immediately.", maxLag))
                .priority(AgentDecision.Priority.CRITICAL)
                .confidence(0.9)
                .execution(() -> {
                    logger.info("🚀 Executing consumer scaling due to critical lag: {}", maxLag);
                    // Implementation would integrate with your auto-scaler
                    triggerConsumerScaling(2.0); // Scale by 2x
                })
                .build();
        } else if (maxLag > lagThreshold) {
            // Moderate lag - optimize consumer configuration
            return createDecision()
                .action("OPTIMIZE_CONSUMER_CONFIG")
                .description(String.format("Moderate consumer lag detected: %d. Optimizing consumer configuration.", maxLag))
                .priority(AgentDecision.Priority.HIGH)
                .confidence(0.8)
                .execution(() -> {
                    logger.info("🔧 Optimizing consumer configuration for lag: {}", maxLag);
                    optimizeConsumerConfiguration();
                })
                .build();
        }

        return null;
    }

    private AgentDecision handleLowThroughput(AgentEvent event, AgentContext context) {
        Map<String, Object> performanceData = (Map<String, Object>)
            context.getMonitoringData().get("performance");

        if (performanceData == null) return null;

        double currentThroughput = extractThroughput(performanceData);
        double expectedThroughput = getConfigurationValue("throughput_threshold", 100.0);

        if (currentThroughput < expectedThroughput * 0.7) {
            return createDecision()
                .action("THROUGHPUT_OPTIMIZATION")
                .description(String.format("Low throughput detected: %.2f msgs/sec (expected: %.2f)",
                    currentThroughput, expectedThroughput))
                .priority(AgentDecision.Priority.HIGH)
                .confidence(0.85)
                .execution(() -> {
                    logger.info("📈 Optimizing throughput from {:.2f} to target {:.2f}",
                        currentThroughput, expectedThroughput);
                    optimizeThroughput();
                })
                .build();
        }

        return null;
    }

    private AgentDecision handlePerformanceDegradation(AgentEvent event, AgentContext context) {
        return createDecision()
            .action("PERFORMANCE_ANALYSIS")
            .description("Analyzing performance degradation patterns and recommending optimizations")
            .priority(AgentDecision.Priority.MEDIUM)
            .confidence(0.75)
            .execution(() -> {
                logger.info("🔍 Performing comprehensive performance analysis");
                analyzePerformanceTrends(context);
            })
            .build();
    }

    private AgentDecision performHealthOptimization(AgentEvent event, AgentContext context) {
        if (!isConfigurationEnabled("auto_optimization", true)) {
            return null;
        }

        return createDecision()
            .action("PROACTIVE_OPTIMIZATION")
            .description("Performing proactive performance optimization based on current metrics")
            .priority(AgentDecision.Priority.LOW)
            .confidence(0.7)
            .execution(() -> {
                logger.debug("🎯 Running proactive performance optimization");
                performProactiveOptimization(context);
            })
            .build();
    }

    // Helper methods for performance optimization
    private long extractMaxLag(Map<String, Object> lagData) {
        // Extract maximum lag from lag data structure
        return lagData.values().stream()
            .filter(v -> v instanceof Number)
            .mapToLong(v -> ((Number) v).longValue())
            .max()
            .orElse(0L);
    }

    private double extractThroughput(Map<String, Object> performanceData) {
        Object throughput = performanceData.get("throughput");
        return throughput instanceof Number ? ((Number) throughput).doubleValue() : 0.0;
    }

    private void triggerConsumerScaling(double scaleFactor) {
        try {
            // Integration point with IntelligentAutoScaler
            logger.info("🔄 Triggering consumer scaling with factor: {}", scaleFactor);
            // Implementation would call your auto-scaler
        } catch (Exception e) {
            logger.error("❌ Failed to trigger consumer scaling", e);
            metrics.recordFailedAction();
        }
    }

    private void optimizeConsumerConfiguration() {
        try {
            logger.info("🔧 Optimizing consumer configuration parameters");
            // Implementation would adjust consumer settings
            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to optimize consumer configuration", e);
            metrics.recordFailedAction();
        }
    }

    private void optimizeThroughput() {
        try {
            logger.info("📈 Applying throughput optimization strategies");
            // Implementation would optimize batch sizes, fetch sizes, etc.
            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to optimize throughput", e);
            metrics.recordFailedAction();
        }
    }

    private void analyzePerformanceTrends(AgentContext context) {
        try {
            logger.info("📊 Analyzing performance trends for predictive optimization");
            // Implementation would analyze historical performance data
            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to analyze performance trends", e);
            metrics.recordFailedAction();
        }
    }

    private void performProactiveOptimization(AgentContext context) {
        try {
            logger.debug("🎯 Performing proactive optimization based on current metrics");
            // Implementation would make preemptive optimizations
            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to perform proactive optimization", e);
            metrics.recordFailedAction();
        }
    }
}
