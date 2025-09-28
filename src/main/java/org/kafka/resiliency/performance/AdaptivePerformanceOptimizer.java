package org.kafka.resiliency.performance;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.DoubleAdder;

/**
 * Advanced performance optimization and tuning for Kafka consumers
 * Implements adaptive algorithms similar to Netflix's Hystrix and AWS auto-scaling
 */
@Component
public class AdaptivePerformanceOptimizer {

    private static final Logger logger = LoggerFactory.getLogger(AdaptivePerformanceOptimizer.class);

    private final KafkaMetricsCollector metricsCollector;
    private final ScheduledExecutorService scheduler;

    // Performance metrics tracking
    private final ConcurrentHashMap<String, PerformanceMetrics> topicMetrics = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, OptimizationRecommendation> recommendations = new ConcurrentHashMap<>();

    public AdaptivePerformanceOptimizer(KafkaMetricsCollector metricsCollector) {
        this.metricsCollector = metricsCollector;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "performance-optimizer");
            t.setDaemon(true);
            return t;
        });

        // Schedule performance analysis every 30 seconds
        scheduler.scheduleAtFixedRate(this::analyzeAndOptimize, 30, 30, TimeUnit.SECONDS);
    }

    /**
     * Record message processing performance
     */
    public void recordProcessingMetrics(String topic, long processingTimeMs, int messageSize, boolean success) {
        PerformanceMetrics metrics = topicMetrics.computeIfAbsent(topic, k -> new PerformanceMetrics());

        metrics.totalMessages.incrementAndGet();
        metrics.totalProcessingTime.add(processingTimeMs);
        metrics.totalMessageSize.add(messageSize);

        if (success) {
            metrics.successfulMessages.incrementAndGet();
        } else {
            metrics.failedMessages.incrementAndGet();
        }

        // Update moving averages
        updateMovingAverages(metrics, processingTimeMs, messageSize);
    }

    /**
     * Get optimization recommendations for a topic
     */
    public OptimizationRecommendation getRecommendations(String topic) {
        return recommendations.get(topic);
    }

    /**
     * Analyze performance and generate optimization recommendations
     */
    private void analyzeAndOptimize() {
        topicMetrics.forEach((topic, metrics) -> {
            try {
                OptimizationRecommendation recommendation = analyzeTopicPerformance(topic, metrics);
                recommendations.put(topic, recommendation);

                if (recommendation.hasRecommendations()) {
                    logger.info("Performance recommendations for topic '{}': {}", topic, recommendation);
                }

            } catch (Exception e) {
                logger.error("Error analyzing performance for topic: {}", topic, e);
            }
        });
    }

    /**
     * Analyze topic performance and generate recommendations
     */
    private OptimizationRecommendation analyzeTopicPerformance(String topic, PerformanceMetrics metrics) {
        OptimizationRecommendation recommendation = new OptimizationRecommendation(topic);

        double avgProcessingTime = metrics.getAverageProcessingTime();
        double errorRate = metrics.getErrorRate();
        double throughput = metrics.getThroughput();

        // Analyze processing time
        if (avgProcessingTime > 1000) { // > 1 second
            recommendation.addRecommendation(
                RecommendationType.PROCESSING_TIME,
                "High processing time detected (" + avgProcessingTime + "ms). " +
                "Consider optimizing message processing logic or increasing parallelism."
            );
        }

        // Analyze error rate
        if (errorRate > 0.05) { // > 5%
            recommendation.addRecommendation(
                RecommendationType.ERROR_RATE,
                "High error rate detected (" + String.format("%.2f%%", errorRate * 100) + "). " +
                "Review error handling and retry strategies."
            );
        }

        // Analyze throughput
        if (throughput < 10) { // < 10 messages per second
            recommendation.addRecommendation(
                RecommendationType.THROUGHPUT,
                "Low throughput detected (" + throughput + " msg/s). " +
                "Consider increasing consumer instances or optimizing processing."
            );
        }

        // Memory usage analysis
        double avgMessageSize = metrics.getAverageMessageSize();
        if (avgMessageSize > 1024 * 1024) { // > 1MB
            recommendation.addRecommendation(
                RecommendationType.MEMORY,
                "Large message size detected (" + (avgMessageSize / 1024 / 1024) + "MB). " +
                "Consider message compression or streaming processing."
            );
        }

        return recommendation;
    }

    /**
     * Update exponential moving averages
     */
    private void updateMovingAverages(PerformanceMetrics metrics, long processingTime, int messageSize) {
        double alpha = 0.1; // Smoothing factor

        if (metrics.avgProcessingTime == 0) {
            metrics.avgProcessingTime = processingTime;
        } else {
            metrics.avgProcessingTime = alpha * processingTime + (1 - alpha) * metrics.avgProcessingTime;
        }

        if (metrics.avgMessageSize == 0) {
            metrics.avgMessageSize = messageSize;
        } else {
            metrics.avgMessageSize = alpha * messageSize + (1 - alpha) * metrics.avgMessageSize;
        }
    }

    /**
     * Performance metrics for a topic
     */
    private static class PerformanceMetrics {
        final AtomicLong totalMessages = new AtomicLong();
        final AtomicLong successfulMessages = new AtomicLong();
        final AtomicLong failedMessages = new AtomicLong();
        final DoubleAdder totalProcessingTime = new DoubleAdder();
        final DoubleAdder totalMessageSize = new DoubleAdder();

        volatile double avgProcessingTime = 0;
        volatile double avgMessageSize = 0;
        volatile long lastResetTime = System.currentTimeMillis();

        double getAverageProcessingTime() {
            return avgProcessingTime;
        }

        double getAverageMessageSize() {
            return avgMessageSize;
        }

        double getErrorRate() {
            long total = totalMessages.get();
            return total > 0 ? (double) failedMessages.get() / total : 0.0;
        }

        double getThroughput() {
            long timeDiff = System.currentTimeMillis() - lastResetTime;
            return timeDiff > 0 ? (totalMessages.get() * 1000.0) / timeDiff : 0.0;
        }
    }

    /**
     * Optimization recommendation
     */
    public static class OptimizationRecommendation {
        private final String topic;
        private final ConcurrentHashMap<RecommendationType, String> recommendations = new ConcurrentHashMap<>();
        private final long timestamp = System.currentTimeMillis();

        public OptimizationRecommendation(String topic) {
            this.topic = topic;
        }

        public void addRecommendation(RecommendationType type, String message) {
            recommendations.put(type, message);
        }

        public boolean hasRecommendations() {
            return !recommendations.isEmpty();
        }

        public String getTopic() { return topic; }
        public ConcurrentHashMap<RecommendationType, String> getRecommendations() { return recommendations; }
        public long getTimestamp() { return timestamp; }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            recommendations.forEach((type, message) -> {
                sb.append(type).append(": ").append(message).append("; ");
            });
            return sb.toString();
        }
    }

    /**
     * Types of optimization recommendations
     */
    public enum RecommendationType {
        PROCESSING_TIME,
        ERROR_RATE,
        THROUGHPUT,
        MEMORY,
        NETWORK,
        CPU
    }

    /**
     * Shutdown the optimizer
     */
    public void shutdown() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
