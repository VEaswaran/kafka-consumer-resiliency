package org.kafka.resiliency.agent;

import org.kafka.resiliency.agent.core.AgentEvent;
import org.kafka.resiliency.monitoring.KafkaMonitoringService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

/**
 * 🔄 Service that automatically triggers AI agents based on monitoring data
 *
 * This service bridges your existing monitoring system with the AI agents,
 * automatically generating events when certain conditions are detected.
 */
@Service
@ConditionalOnProperty(prefix = "kcr.ai-agent", name = "enabled", havingValue = "true")
public class MonitoringEventTrigger {

    private static final Logger logger = LoggerFactory.getLogger(MonitoringEventTrigger.class);

    private final KafkaMonitoringService monitoringService;
    private final AIAgentManager aiAgentManager;

    public MonitoringEventTrigger(KafkaMonitoringService monitoringService,
                                 AIAgentManager aiAgentManager) {
        this.monitoringService = monitoringService;
        this.aiAgentManager = aiAgentManager;
        logger.info("🔄 Monitoring Event Trigger initialized");
    }

    /**
     * Periodically analyze monitoring data and trigger AI agents
     */
    @Scheduled(fixedRateString = "${kcr.ai-agent.analysis-interval-seconds:30}000")
    public void analyzeAndTriggerEvents() {
        try {
            logger.debug("🔍 Analyzing monitoring data for AI agent triggers");

            // Check consumer lag
            checkConsumerLag();

            // Check performance metrics
            checkPerformanceMetrics();

            // Check circuit breaker status
            checkCircuitBreakers();

            // Check broker health
            checkBrokerHealth();

            // Check for anomalies
            triggerAnomalyDetection();

        } catch (Exception e) {
            logger.error("❌ Error in monitoring event trigger", e);
        }
    }

    private void checkConsumerLag() {
        try {
            List<KafkaMonitoringService.ConsumerLagData> lagData = monitoringService.getConsumerLagData();

            for (KafkaMonitoringService.ConsumerLagData lag : lagData) {
                if (lag.getTotalLag() > 1000) { // High lag threshold
                    AgentEvent event = AgentEvent.builder()
                        .type("HIGH_CONSUMER_LAG")
                        .description(String.format("High consumer lag detected: %d for group %s",
                            lag.getTotalLag(), lag.getConsumerGroup()))
                        .severity(lag.getTotalLag() > 5000 ?
                            AgentEvent.Severity.CRITICAL : AgentEvent.Severity.HIGH)
                        .source("MonitoringEventTrigger")
                        .build();

                    aiAgentManager.submitEvent(event);
                    logger.info("🚨 Triggered HIGH_CONSUMER_LAG event for group: {}", lag.getConsumerGroup());
                }
            }
        } catch (Exception e) {
            logger.error("❌ Error checking consumer lag", e);
        }
    }

    private void checkPerformanceMetrics() {
        try {
            KafkaMonitoringService.ApplicationPerformanceData performance =
                monitoringService.getApplicationPerformance();

            // Check throughput
            if (performance.getMessagesPerSecond() < 50) { // Low throughput threshold
                AgentEvent event = AgentEvent.builder()
                    .type("LOW_THROUGHPUT")
                    .description(String.format("Low throughput detected: %.2f messages/sec",
                        performance.getMessagesPerSecond()))
                    .severity(AgentEvent.Severity.MEDIUM)
                    .source("MonitoringEventTrigger")
                    .build();

                aiAgentManager.submitEvent(event);
                logger.info("📉 Triggered LOW_THROUGHPUT event");
            }

            // Check error rate
            if (performance.getErrorRate() > 0.05) { // 5% error rate threshold
                AgentEvent event = AgentEvent.builder()
                    .type("HIGH_ERROR_RATE")
                    .description(String.format("High error rate detected: %.2f%%",
                        performance.getErrorRate() * 100))
                    .severity(performance.getErrorRate() > 0.1 ?
                        AgentEvent.Severity.CRITICAL : AgentEvent.Severity.HIGH)
                    .source("MonitoringEventTrigger")
                    .build();

                aiAgentManager.submitEvent(event);
                logger.info("❌ Triggered HIGH_ERROR_RATE event");
            }

        } catch (Exception e) {
            logger.error("❌ Error checking performance metrics", e);
        }
    }

    private void checkCircuitBreakers() {
        try {
            List<KafkaMonitoringService.CircuitBreakerData> circuitBreakers =
                monitoringService.getCircuitBreakerStatus();

            for (KafkaMonitoringService.CircuitBreakerData cb : circuitBreakers) {
                if (cb.isOpen()) {
                    AgentEvent event = AgentEvent.builder()
                        .type("CIRCUIT_BREAKER_OPEN")
                        .description(String.format("Circuit breaker OPEN: %s", cb.getTopicName()))
                        .severity(AgentEvent.Severity.HIGH)
                        .source("MonitoringEventTrigger")
                        .build();

                    aiAgentManager.submitEvent(event);
                    logger.info("⚡ Triggered CIRCUIT_BREAKER_OPEN event for: {}", cb.getTopicName());
                }
            }
        } catch (Exception e) {
            logger.error("❌ Error checking circuit breakers", e);
        }
    }

    private void checkBrokerHealth() {
        try {
            List<KafkaMonitoringService.BrokerHealthData> brokers =
                monitoringService.getBrokerHealth();

            long unhealthyBrokers = brokers.stream()
                .filter(broker -> !broker.isHealthy())
                .count();

            if (unhealthyBrokers > 0) {
                AgentEvent event = AgentEvent.builder()
                    .type("BROKER_FAILURE")
                    .description(String.format("%d unhealthy brokers detected", unhealthyBrokers))
                    .severity(unhealthyBrokers > brokers.size() / 2 ?
                        AgentEvent.Severity.CRITICAL : AgentEvent.Severity.HIGH)
                    .source("MonitoringEventTrigger")
                    .build();

                aiAgentManager.submitEvent(event);
                logger.info("🔥 Triggered BROKER_FAILURE event for {} brokers", unhealthyBrokers);
            }

            // Check multi-broker status if available
            try {
                KafkaMonitoringService.MultiBrokerStatus multiBrokerStatus =
                    monitoringService.getMultiBrokerStatus();

                if (multiBrokerStatus != null && multiBrokerStatus.getHealthyBrokers() < 2) {
                    AgentEvent event = AgentEvent.builder()
                        .type("BROKER_DEGRADATION")
                        .description("Multi-broker system degraded - insufficient healthy brokers")
                        .severity(AgentEvent.Severity.HIGH)
                        .source("MonitoringEventTrigger")
                        .build();

                    aiAgentManager.submitEvent(event);
                    logger.info("⚠️ Triggered BROKER_DEGRADATION event");
                }
            } catch (Exception e) {
                logger.debug("Multi-broker status not available: {}", e.getMessage());
            }

        } catch (Exception e) {
            logger.error("❌ Error checking broker health", e);
        }
    }

    private void triggerAnomalyDetection() {
        try {
            // Trigger periodic anomaly detection
            AgentEvent event = AgentEvent.builder()
                .type("ANOMALY_DETECTION")
                .description("Periodic anomaly detection scan")
                .severity(AgentEvent.Severity.LOW)
                .source("MonitoringEventTrigger")
                .build();

            aiAgentManager.submitEvent(event);
            logger.debug("🕵️ Triggered ANOMALY_DETECTION event");

        } catch (Exception e) {
            logger.error("❌ Error triggering anomaly detection", e);
        }
    }

    /**
     * Manually trigger specific event types (useful for testing)
     */
    public void triggerEvent(String eventType, String description, AgentEvent.Severity severity) {
        AgentEvent event = AgentEvent.builder()
            .type(eventType)
            .description(description)
            .severity(severity)
            .source("ManualTrigger")
            .build();

        aiAgentManager.submitEvent(event);
        logger.info("🎯 Manually triggered {} event", eventType);
    }

    /**
     * Trigger predictive analysis
     */
    @Scheduled(fixedRateString = "${kcr.ai-agent.predictive-analysis-interval:300}000") // 5 minutes
    public void triggerPredictiveAnalysis() {
        try {
            AgentEvent event = AgentEvent.builder()
                .type("PREDICTIVE_ANALYSIS")
                .description("Scheduled predictive analysis")
                .severity(AgentEvent.Severity.LOW)
                .source("ScheduledTrigger")
                .build();

            aiAgentManager.submitEvent(event);
            logger.debug("🔮 Triggered PREDICTIVE_ANALYSIS event");

        } catch (Exception e) {
            logger.error("❌ Error triggering predictive analysis", e);
        }
    }
}
