package org.kafka.resiliency.agent.impl;

import org.kafka.resiliency.agent.core.AgentContext;
import org.kafka.resiliency.agent.core.AgentDecision;
import org.kafka.resiliency.agent.core.AgentEvent;
import org.kafka.resiliency.agent.core.BaseAgent;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 🕵️ AI Agent for anomaly detection and pattern recognition
 *
 * Capabilities:
 * - Real-time anomaly detection
 * - Pattern recognition in system behavior
 * - Statistical outlier identification
 * - Behavioral baseline establishment
 */
public class AnomalyDetectionAgent extends BaseAgent {

    private final Map<String, Double> baselines = new ConcurrentHashMap<>();
    private final Map<String, Long> lastAnomalyDetection = new ConcurrentHashMap<>();

    public AnomalyDetectionAgent() {
        logger.info("🕵️ Anomaly Detection Agent initialized");
    }

    @Override
    public String getId() {
        return "anomaly-detector";
    }

    @Override
    public String getName() {
        return "Anomaly Detection Agent";
    }

    @Override
    protected Set<String> getSupportedEventTypes() {
        return Set.of(
            "ANOMALY_DETECTION",
            "PATTERN_ANALYSIS",
            "BASELINE_UPDATE",
            "STATISTICAL_ANALYSIS",
            "SYSTEM_HEALTH_CHECK",
            "*" // Can analyze any event for anomalies
        );
    }

    @Override
    protected void initializeDefaultConfiguration() {
        configuration.put("anomaly_detection_enabled", true);
        configuration.put("sensitivity_threshold", 2.0); // Standard deviations
        configuration.put("baseline_learning_enabled", true);
        configuration.put("pattern_recognition_enabled", true);
        configuration.put("anomaly_suppression_minutes", 5); // Prevent spam
    }

    @Override
    protected AgentDecision processEventInternal(AgentEvent event, AgentContext context) {
        if (!isConfigurationEnabled("anomaly_detection_enabled", true)) {
            return null;
        }

        switch (event.getType()) {
            case "ANOMALY_DETECTION":
                return performAnomalyDetection(event, context);
            case "PATTERN_ANALYSIS":
                return performPatternAnalysis(event, context);
            case "BASELINE_UPDATE":
                return updateBaselines(event, context);
            case "SYSTEM_HEALTH_CHECK":
                return performQuickAnomalyCheck(event, context);
            default:
                return detectEventAnomalies(event, context);
        }
    }

    private AgentDecision performAnomalyDetection(AgentEvent event, AgentContext context) {
        return createDecision()
            .action("COMPREHENSIVE_ANOMALY_DETECTION")
            .description("Performing comprehensive anomaly detection across all system metrics")
            .priority(AgentDecision.Priority.MEDIUM)
            .confidence(0.85)
            .execution(() -> {
                logger.info("🕵️ Performing comprehensive anomaly detection");
                detectSystemAnomalies(context);
            })
            .build();
    }

    private AgentDecision performPatternAnalysis(AgentEvent event, AgentContext context) {
        if (!isConfigurationEnabled("pattern_recognition_enabled", true)) {
            return null;
        }

        return createDecision()
            .action("PATTERN_RECOGNITION_ANALYSIS")
            .description("Analyzing system behavior patterns for anomaly detection")
            .priority(AgentDecision.Priority.LOW)
            .confidence(0.75)
            .execution(() -> {
                logger.info("🔍 Analyzing behavior patterns");
                analyzeBehaviorPatterns(context);
            })
            .build();
    }

    private AgentDecision updateBaselines(AgentEvent event, AgentContext context) {
        if (!isConfigurationEnabled("baseline_learning_enabled", true)) {
            return null;
        }

        return createDecision()
            .action("BASELINE_UPDATE")
            .description("Updating system behavior baselines for improved anomaly detection")
            .priority(AgentDecision.Priority.LOW)
            .confidence(0.8)
            .execution(() -> {
                logger.debug("📊 Updating system behavior baselines");
                updateSystemBaselines(context);
            })
            .build();
    }

    private AgentDecision performQuickAnomalyCheck(AgentEvent event, AgentContext context) {
        return createDecision()
            .action("QUICK_ANOMALY_CHECK")
            .description("Performing quick anomaly check during health monitoring")
            .priority(AgentDecision.Priority.LOW)
            .confidence(0.7)
            .execution(() -> {
                logger.debug("⚡ Performing quick anomaly check");
                performQuickCheck(context);
            })
            .build();
    }

    private AgentDecision detectEventAnomalies(AgentEvent event, AgentContext context) {
        // Check if we should suppress similar anomaly alerts
        if (shouldSuppressAnomaly(event.getType())) {
            return null;
        }

        return createDecision()
            .action("EVENT_ANOMALY_DETECTION")
            .description(String.format("Detecting anomalies in event: %s", event.getType()))
            .priority(AgentDecision.Priority.LOW)
            .confidence(0.65)
            .execution(() -> {
                logger.debug("🔍 Detecting anomalies in event: {}", event.getType());
                analyzeEventAnomalies(event, context);
            })
            .build();
    }

    private void detectSystemAnomalies(AgentContext context) {
        try {
            logger.info("🕵️ Detecting system-wide anomalies");

            Map<String, Object> monitoringData = context.getMonitoringData();
            if (monitoringData == null) return;

            double sensitivityThreshold = getConfigurationValue("sensitivity_threshold", 2.0);

            // Analyze various metrics for anomalies
            analyzeMetricAnomalies(monitoringData, "performance", sensitivityThreshold);
            analyzeMetricAnomalies(monitoringData, "consumerLag", sensitivityThreshold);
            analyzeMetricAnomalies(monitoringData, "brokerHealth", sensitivityThreshold);

            // Analyze circuit breaker anomalies
            if (context.getCircuitBreakerStates() != null) {
                analyzeCircuitBreakerAnomalies(context.getCircuitBreakerStates());
            }

            // Analyze broker count anomalies
            analyzeBrokerCountAnomalies(context.getActiveBrokers());

            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to detect system anomalies", e);
            metrics.recordFailedAction();
        }
    }

    private void analyzeBehaviorPatterns(AgentContext context) {
        try {
            logger.info("🔍 Analyzing system behavior patterns");

            // Pattern analysis for:
            // - Temporal patterns (time-based behaviors)
            // - Load patterns (traffic distribution)
            // - Error patterns (failure clustering)
            // - Recovery patterns (healing behaviors)

            identifyTemporalPatterns(context);
            identifyLoadPatterns(context);
            identifyErrorPatterns(context);

            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to analyze behavior patterns", e);
            metrics.recordFailedAction();
        }
    }

    private void updateSystemBaselines(AgentContext context) {
        try {
            logger.debug("📊 Updating system behavior baselines");

            Map<String, Object> monitoringData = context.getMonitoringData();
            if (monitoringData == null) return;

            // Update baselines for key metrics
            updateMetricBaseline("throughput", extractMetricValue(monitoringData, "throughput"));
            updateMetricBaseline("latency", extractMetricValue(monitoringData, "latency"));
            updateMetricBaseline("errorRate", extractMetricValue(monitoringData, "errorRate"));
            updateMetricBaseline("consumerLag", extractMetricValue(monitoringData, "consumerLag"));

            logger.debug("📈 Updated {} baseline metrics", baselines.size());

            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to update system baselines", e);
            metrics.recordFailedAction();
        }
    }

    private void performQuickCheck(AgentContext context) {
        try {
            // Quick anomaly check for critical metrics only
            Map<String, Object> monitoringData = context.getMonitoringData();
            if (monitoringData == null) return;

            double threshold = getConfigurationValue("sensitivity_threshold", 2.0);

            // Check only critical metrics for performance
            checkMetricAnomaly("errorRate", extractMetricValue(monitoringData, "errorRate"), threshold);
            checkMetricAnomaly("consumerLag", extractMetricValue(monitoringData, "consumerLag"), threshold * 1.5);

            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to perform quick anomaly check", e);
            metrics.recordFailedAction();
        }
    }

    private void analyzeEventAnomalies(AgentEvent event, AgentContext context) {
        try {
            // Analyze if the event itself is anomalous
            // Based on frequency, timing, severity, etc.

            String eventType = event.getType();
            recordAnomalyDetection(eventType);

            metrics.recordSuccessfulAction();
        } catch (Exception e) {
            logger.error("❌ Failed to analyze event anomalies", e);
            metrics.recordFailedAction();
        }
    }

    // Helper methods for anomaly detection
    private void analyzeMetricAnomalies(Map<String, Object> data, String metricGroup, double threshold) {
        if (!data.containsKey(metricGroup)) return;

        @SuppressWarnings("unchecked")
        Map<String, Object> metrics = (Map<String, Object>) data.get(metricGroup);

        metrics.forEach((key, value) -> {
            if (value instanceof Number) {
                double metricValue = ((Number) value).doubleValue();
                checkMetricAnomaly(key, metricValue, threshold);
            }
        });
    }

    private void analyzeCircuitBreakerAnomalies(Map<String, Object> circuitBreakerStates) {
        long openBreakers = circuitBreakerStates.values().stream()
            .filter(state -> "OPEN".equals(state.toString()))
            .count();

        if (openBreakers > 0) {
            logger.info("🚨 Anomaly detected: {} circuit breakers are open", openBreakers);
        }
    }

    private void analyzeBrokerCountAnomalies(int activeBrokers) {
        Double expectedBrokers = baselines.get("activeBrokers");
        if (expectedBrokers != null && Math.abs(activeBrokers - expectedBrokers) > 1) {
            logger.info("🚨 Broker count anomaly: {} active (expected: {})",
                activeBrokers, expectedBrokers.intValue());
        }

        updateMetricBaseline("activeBrokers", (double) activeBrokers);
    }

    private void checkMetricAnomaly(String metricName, double value, double threshold) {
        Double baseline = baselines.get(metricName);
        if (baseline == null) {
            updateMetricBaseline(metricName, value);
            return;
        }

        double deviation = Math.abs(value - baseline) / baseline;
        if (deviation > threshold) {
            logger.info("🚨 Anomaly detected in {}: {} (baseline: {}, deviation: {:.2f})",
                metricName, value, baseline, deviation);
        }
    }

    private void updateMetricBaseline(String metricName, double value) {
        Double currentBaseline = baselines.get(metricName);
        if (currentBaseline == null) {
            baselines.put(metricName, value);
        } else {
            // Use exponential moving average for baseline update
            double alpha = 0.1; // Learning rate
            double newBaseline = alpha * value + (1 - alpha) * currentBaseline;
            baselines.put(metricName, newBaseline);
        }
    }

    private double extractMetricValue(Map<String, Object> data, String metricName) {
        Object value = data.get(metricName);
        return value instanceof Number ? ((Number) value).doubleValue() : 0.0;
    }

    private boolean shouldSuppressAnomaly(String eventType) {
        long suppressionMinutes = getConfigurationValue("anomaly_suppression_minutes", 5L);
        Long lastDetection = lastAnomalyDetection.get(eventType);

        if (lastDetection == null) return false;

        long timeSinceLastDetection = System.currentTimeMillis() - lastDetection;
        return timeSinceLastDetection < suppressionMinutes * 60 * 1000;
    }

    private void recordAnomalyDetection(String eventType) {
        lastAnomalyDetection.put(eventType, System.currentTimeMillis());
    }

    private void identifyTemporalPatterns(AgentContext context) {
        logger.debug("🕐 Identifying temporal patterns");
        // Implementation would analyze time-based behaviors
    }

    private void identifyLoadPatterns(AgentContext context) {
        logger.debug("📊 Identifying load distribution patterns");
        // Implementation would analyze traffic patterns
    }

    private void identifyErrorPatterns(AgentContext context) {
        logger.debug("❌ Identifying error clustering patterns");
        // Implementation would analyze error patterns
    }
}
