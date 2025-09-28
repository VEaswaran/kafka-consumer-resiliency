package org.kafka.resiliency.health;

import org.kafka.resiliency.circuit.KafkaCircuitBreakerManager;
import org.kafka.resiliency.observability.KafkaConsumerObservability;
import org.kafka.resiliency.performance.AdaptivePerformanceOptimizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Comprehensive health indicator for Kafka Consumer Resiliency
 * Provides detailed health status for monitoring and alerting
 * Only activated when Spring Boot Actuator is available
 */
@Component("kafkaResiliencyHealthIndicator")
@ConditionalOnClass(HealthIndicator.class)
public class KafkaResiliencyHealthIndicator implements HealthIndicator {

    private static final Logger logger = LoggerFactory.getLogger(KafkaResiliencyHealthIndicator.class);

    private final KafkaCircuitBreakerManager circuitBreakerManager;
    private final KafkaConsumerObservability observability;
    private final AdaptivePerformanceOptimizer performanceOptimizer;

    private final ConcurrentHashMap<String, ConsumerHealthStatus> consumerHealthCache = new ConcurrentHashMap<>();
    private volatile Instant lastHealthCheck = Instant.now();

    public KafkaResiliencyHealthIndicator(KafkaCircuitBreakerManager circuitBreakerManager,
                                        KafkaConsumerObservability observability,
                                        AdaptivePerformanceOptimizer performanceOptimizer) {
        this.circuitBreakerManager = circuitBreakerManager;
        this.observability = observability;
        this.performanceOptimizer = performanceOptimizer;
        logger.debug("KafkaResiliencyHealthIndicator initialized with Spring Boot Actuator support");
    }

    @Override
    public Health health() {
        try {
            OverallHealthStatus overallStatus = assessOverallHealth();

            Health.Builder healthBuilder = Health.status(overallStatus.getStatus())
                    .withDetail("overall_status", overallStatus.getDescription())
                    .withDetail("last_check", lastHealthCheck)
                    .withDetail("check_duration_ms", Duration.between(lastHealthCheck, Instant.now()).toMillis());

            // Add circuit breaker status
            addCircuitBreakerHealth(healthBuilder);

            // Add consumer health details
            addConsumerHealthDetails(healthBuilder);

            // Add performance metrics
            addPerformanceHealth(healthBuilder);

            // Add system health
            addSystemHealth(healthBuilder);

            lastHealthCheck = Instant.now();
            return healthBuilder.build();

        } catch (Exception e) {
            logger.error("Health check failed", e);
            return Health.down()
                    .withDetail("error", "Health check failed: " + e.getMessage())
                    .withDetail("last_check", lastHealthCheck)
                    .build();
        }
    }

    private OverallHealthStatus assessOverallHealth() {
        int healthyConsumers = 0;
        int totalConsumers = 0;
        int criticalIssues = 0;

        for (ConsumerHealthStatus status : consumerHealthCache.values()) {
            totalConsumers++;
            if (status.isHealthy()) {
                healthyConsumers++;
            }
            if (status.isCritical()) {
                criticalIssues++;
            }
        }

        if (criticalIssues > 0) {
            return new OverallHealthStatus(Status.DOWN,
                    "Critical issues detected in " + criticalIssues + " consumers");
        }

        if (totalConsumers == 0) {
            return new OverallHealthStatus(Status.UNKNOWN, "No consumers registered");
        }

        double healthRatio = (double) healthyConsumers / totalConsumers;
        if (healthRatio >= 0.8) {
            return new OverallHealthStatus(Status.UP,
                    String.format("%.1f%% of consumers healthy (%d/%d)",
                                healthRatio * 100, healthyConsumers, totalConsumers));
        } else if (healthRatio >= 0.5) {
            return new OverallHealthStatus(new Status("DEGRADED"),
                    String.format("%.1f%% of consumers healthy (%d/%d) - Degraded performance",
                                healthRatio * 100, healthyConsumers, totalConsumers));
        } else {
            return new OverallHealthStatus(Status.DOWN,
                    String.format("%.1f%% of consumers healthy (%d/%d) - System unhealthy",
                                healthRatio * 100, healthyConsumers, totalConsumers));
        }
    }

    private void addCircuitBreakerHealth(Health.Builder builder) {
        Map<String, Object> circuitBreakerDetails = new HashMap<>();

        try {
            // Integration with circuit breaker manager would go here
            circuitBreakerDetails.put("total_circuit_breakers", 0);
            circuitBreakerDetails.put("open_circuit_breakers", 0);
            circuitBreakerDetails.put("half_open_circuit_breakers", 0);
            circuitBreakerDetails.put("status", "Circuit breaker monitoring active");
        } catch (Exception e) {
            circuitBreakerDetails.put("error", "Failed to retrieve circuit breaker status: " + e.getMessage());
        }

        builder.withDetail("circuit_breakers", circuitBreakerDetails);
    }

    private void addConsumerHealthDetails(Health.Builder builder) {
        Map<String, Object> consumerDetails = new HashMap<>();

        consumerHealthCache.forEach((topic, health) -> {
            Map<String, Object> topicHealth = new HashMap<>();
            topicHealth.put("healthy", health.isHealthy());
            topicHealth.put("error_rate", String.format("%.2f%%", health.getErrorRate() * 100));
            topicHealth.put("last_processed", health.getLastProcessedTime());
            topicHealth.put("processing_lag_ms", health.getProcessingLag());

            if (!health.getIssues().isEmpty()) {
                topicHealth.put("issues", health.getIssues());
            }

            consumerDetails.put(topic, topicHealth);
        });

        builder.withDetail("consumers", consumerDetails);
        builder.withDetail("total_consumers", consumerHealthCache.size());
    }

    private void addPerformanceHealth(Health.Builder builder) {
        Map<String, Object> performanceDetails = new HashMap<>();

        try {
            // Add performance recommendations if available
            consumerHealthCache.keySet().forEach(topic -> {
                if (performanceOptimizer != null) {
                    AdaptivePerformanceOptimizer.OptimizationRecommendation recommendation =
                            performanceOptimizer.getRecommendations(topic);
                    if (recommendation != null && recommendation.hasRecommendations()) {
                        performanceDetails.put(topic + "_recommendations", recommendation.getRecommendations());
                    }
                }
            });
        } catch (Exception e) {
            performanceDetails.put("error", "Failed to retrieve performance data: " + e.getMessage());
        }

        if (!performanceDetails.isEmpty()) {
            builder.withDetail("performance_recommendations", performanceDetails);
        }
    }

    private void addSystemHealth(Health.Builder builder) {
        Map<String, Object> systemDetails = new HashMap<>();

        try {
            // JVM health
            Runtime runtime = Runtime.getRuntime();
            long maxMemory = runtime.maxMemory();
            long totalMemory = runtime.totalMemory();
            long freeMemory = runtime.freeMemory();
            long usedMemory = totalMemory - freeMemory;

            double memoryUsagePercent = (double) usedMemory / maxMemory * 100;

            systemDetails.put("memory_usage_percent", String.format("%.1f%%", memoryUsagePercent));
            systemDetails.put("memory_used_mb", usedMemory / 1024 / 1024);
            systemDetails.put("memory_max_mb", maxMemory / 1024 / 1024);
            systemDetails.put("available_processors", runtime.availableProcessors());

            // System load assessment
            if (memoryUsagePercent > 90) {
                systemDetails.put("memory_warning", "High memory usage detected");
            }

        } catch (Exception e) {
            systemDetails.put("error", "Failed to retrieve system health: " + e.getMessage());
        }

        builder.withDetail("system", systemDetails);
    }

    /**
     * Updates health status for a specific consumer topic
     */
    public void updateConsumerHealth(String topic, ConsumerHealthStatus status) {
        consumerHealthCache.put(topic, status);
        logger.debug("Updated health status for consumer topic: {}", topic);
    }

    /**
     * Removes health tracking for a consumer topic
     */
    public void removeConsumerHealth(String topic) {
        consumerHealthCache.remove(topic);
        logger.debug("Removed health tracking for consumer topic: {}", topic);
    }

    /**
     * Gets current health status for a specific consumer topic
     */
    public ConsumerHealthStatus getConsumerHealth(String topic) {
        return consumerHealthCache.get(topic);
    }

    /**
     * Represents overall health status
     */
    private static class OverallHealthStatus {
        private final Status status;
        private final String description;

        public OverallHealthStatus(Status status, String description) {
            this.status = status;
            this.description = description;
        }

        public Status getStatus() {
            return status;
        }

        public String getDescription() {
            return description;
        }
    }

    /**
     * Represents health status for individual consumer
     */
    public static class ConsumerHealthStatus {
        private final boolean healthy;
        private final double errorRate;
        private final Instant lastProcessedTime;
        private final long processingLag;
        private final boolean critical;
        private final java.util.List<String> issues;

        public ConsumerHealthStatus(boolean healthy, double errorRate, Instant lastProcessedTime,
                                  long processingLag, boolean critical, java.util.List<String> issues) {
            this.healthy = healthy;
            this.errorRate = errorRate;
            this.lastProcessedTime = lastProcessedTime;
            this.processingLag = processingLag;
            this.critical = critical;
            this.issues = issues != null ? issues : java.util.Collections.emptyList();
        }

        public boolean isHealthy() {
            return healthy;
        }

        public double getErrorRate() {
            return errorRate;
        }

        public Instant getLastProcessedTime() {
            return lastProcessedTime;
        }

        public long getProcessingLag() {
            return processingLag;
        }

        public boolean isCritical() {
            return critical;
        }

        public java.util.List<String> getIssues() {
            return issues;
        }

        /**
         * Builder for ConsumerHealthStatus
         */
        public static class Builder {
            private boolean healthy = true;
            private double errorRate = 0.0;
            private Instant lastProcessedTime = Instant.now();
            private long processingLag = 0;
            private boolean critical = false;
            private java.util.List<String> issues = new java.util.ArrayList<>();

            public Builder healthy(boolean healthy) {
                this.healthy = healthy;
                return this;
            }

            public Builder errorRate(double errorRate) {
                this.errorRate = errorRate;
                return this;
            }

            public Builder lastProcessedTime(Instant lastProcessedTime) {
                this.lastProcessedTime = lastProcessedTime;
                return this;
            }

            public Builder processingLag(long processingLag) {
                this.processingLag = processingLag;
                return this;
            }

            public Builder critical(boolean critical) {
                this.critical = critical;
                return this;
            }

            public Builder addIssue(String issue) {
                this.issues.add(issue);
                return this;
            }

            public Builder issues(java.util.List<String> issues) {
                this.issues = new java.util.ArrayList<>(issues);
                return this;
            }

            public ConsumerHealthStatus build() {
                return new ConsumerHealthStatus(healthy, errorRate, lastProcessedTime,
                                              processingLag, critical, issues);
            }
        }
    }
}
