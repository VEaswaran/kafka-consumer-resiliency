package org.kafka.resiliency.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Enhanced observability for Kafka consumer operations
 * Provides comprehensive metrics, tracing, and health monitoring
 */
@Component
public class KafkaConsumerObservability {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerObservability.class);

    private final MeterRegistry meterRegistry;
    private final Tracer tracer;

    // Metrics storage
    private final ConcurrentHashMap<String, AtomicLong> consumerLag = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> processedMessages = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> failedMessages = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Timer> processingTimers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Counter> retryCounters = new ConcurrentHashMap<>();

    // Constants for default thresholds
    private static final double DEFAULT_ERROR_RATE_THRESHOLD = 0.05; // 5%
    private static final long DEFAULT_SLA_THRESHOLD_MS = 5000; // 5 seconds

    public KafkaConsumerObservability(MeterRegistry meterRegistry,
                                    @Autowired(required = false) Tracer tracer) {
        this.meterRegistry = meterRegistry;
        this.tracer = tracer;
    }

    /**
     * Start tracing for message processing
     */
    public Span startMessageProcessingSpan(String topic, String partition, long offset) {
        if (tracer == null) {
            // Return the singleton no-op span when tracer is not available
            return NoOpSpan.getInstance();
        }

        // Input validation
        if (topic == null || topic.trim().isEmpty()) {
            logger.warn("Invalid topic provided for tracing: {}", topic);
            return NoOpSpan.getInstance();
        }

        return tracer.nextSpan()
                .name("kafka.message.process")
                .tag("kafka.topic", topic)
                .tag("kafka.partition", partition != null ? partition : "unknown")
                .tag("kafka.offset", String.valueOf(offset))
                .start();
    }

    /**
     * Record message processing metrics
     */
    public void recordMessageProcessed(String topic, long processingTimeMs, boolean success) {
        if (topic == null || topic.trim().isEmpty()) {
            logger.warn("Cannot record metrics for null or empty topic");
            return;
        }

        if (processingTimeMs < 0) {
            logger.warn("Invalid processing time: {}ms for topic: {}", processingTimeMs, topic);
            return;
        }

        String key = "topic." + topic.trim();

        // Update processed message count
        processedMessages.computeIfAbsent(key, k -> {
            AtomicLong counter = new AtomicLong();
            meterRegistry.gauge("kafka.messages.processed",
                    io.micrometer.core.instrument.Tags.of("topic", topic),
                    counter, AtomicLong::get);
            return counter;
        }).incrementAndGet();

        // Record processing time
        processingTimers.computeIfAbsent(key, k ->
                Timer.builder("kafka.message.processing.time")
                        .tag("topic", topic)
                        .register(meterRegistry)
        ).record(processingTimeMs, java.util.concurrent.TimeUnit.MILLISECONDS);

        // Record success/failure
        if (!success) {
            failedMessages.computeIfAbsent(key, k -> {
                AtomicLong counter = new AtomicLong();
                meterRegistry.gauge("kafka.messages.failed",
                    io.micrometer.core.instrument.Tags.of("topic", topic),
                    counter, AtomicLong::get);
                return counter;
            }).incrementAndGet();
        }
    }

    /**
     * Record retry attempt
     */
    public void recordRetryAttempt(String topic, String errorType, int attemptNumber) {
        if (topic == null || topic.trim().isEmpty()) {
            logger.warn("Cannot record retry metrics for null or empty topic");
            return;
        }

        // Normalize errorType once
        String normalizedErrorType = (errorType == null || errorType.trim().isEmpty()) ?
            "unknown" : errorType.trim();

        String normalizedTopic = topic.trim();
        String key = normalizedTopic + "." + normalizedErrorType;

        retryCounters.computeIfAbsent(key, k ->
                Counter.builder("kafka.message.retries")
                        .tag("topic", normalizedTopic)
                        .tag("error.type", normalizedErrorType)
                        .tag("attempt.number", String.valueOf(attemptNumber))
                        .register(meterRegistry)
        ).increment();
    }

    /**
     * Update consumer lag metrics
     */
    public void updateConsumerLag(String topic, int partition, long lag) {
        if (topic == null || topic.trim().isEmpty()) {
            logger.warn("Cannot update lag metrics for null or empty topic");
            return;
        }

        if (partition < 0) {
            logger.warn("Invalid partition number: {} for topic: {}", partition, topic);
            return;
        }

        if (lag < 0) {
            logger.warn("Invalid lag value: {} for topic: {} partition: {}", lag, topic, partition);
            return;
        }

        String key = topic.trim() + "." + partition;
        consumerLag.computeIfAbsent(key, k -> {
            AtomicLong lagGauge = new AtomicLong();
            meterRegistry.gauge("kafka.consumer.lag",
                    io.micrometer.core.instrument.Tags.of(
                            "topic", topic,
                            "partition", String.valueOf(partition)
                    ),
                    lagGauge, AtomicLong::get);
            return lagGauge;
        }).set(lag);
    }

    /**
     * Create business metrics for specific use cases
     */
    public void recordBusinessMetric(String metricName, String businessContext, double value) {
        if (metricName == null || metricName.trim().isEmpty()) {
            logger.warn("Cannot record business metric with null or empty metric name");
            return;
        }

        if (businessContext == null || businessContext.trim().isEmpty()) {
            businessContext = "default";
        }

        if (Double.isNaN(value) || Double.isInfinite(value)) {
            logger.warn("Invalid metric value: {} for metric: {}", value, metricName);
            return;
        }

        meterRegistry.gauge("kafka.business." + metricName.trim(),
                io.micrometer.core.instrument.Tags.of("context", businessContext.trim()),
                value);
    }

    /**
     * Record SLA compliance metrics
     */
    public void recordSLACompliance(String topic, long processingTimeMs, long slaThresholdMs) {
        if (topic == null || topic.trim().isEmpty()) {
            logger.warn("Cannot record SLA compliance for null or empty topic");
            return;
        }

        if (processingTimeMs < 0) {
            logger.warn("Invalid processing time: {}ms for SLA compliance check", processingTimeMs);
            return;
        }

        if (slaThresholdMs <= 0) {
            logger.warn("Invalid SLA threshold: {}ms, using default: {}ms", slaThresholdMs, DEFAULT_SLA_THRESHOLD_MS);
            slaThresholdMs = DEFAULT_SLA_THRESHOLD_MS;
        }

        boolean slaCompliant = processingTimeMs <= slaThresholdMs;

        Counter.builder("kafka.sla.compliance")
                .tag("topic", topic.trim())
                .tag("compliant", String.valueOf(slaCompliant))
                .register(meterRegistry)
                .increment();

        if (!slaCompliant) {
            logger.warn("SLA violation detected for topic: {} - Processing time: {}ms, Threshold: {}ms",
                       topic.trim(), processingTimeMs, slaThresholdMs);
        }
    }

    /**
     * Health check for consumer metrics with configurable threshold
     */
    public ConsumerHealth getConsumerHealth(String topic, double errorRateThreshold) {
        if (topic == null || topic.trim().isEmpty()) {
            logger.warn("Cannot get consumer health for null or empty topic");
            return new ConsumerHealth(topic, 0, 0, 0.0, false);
        }

        if (errorRateThreshold < 0 || errorRateThreshold > 1) {
            logger.warn("Invalid error rate threshold: {}, using default: {}", errorRateThreshold, DEFAULT_ERROR_RATE_THRESHOLD);
            errorRateThreshold = DEFAULT_ERROR_RATE_THRESHOLD;
        }

        String key = "topic." + topic.trim();

        AtomicLong processed = processedMessages.get(key);
        AtomicLong failed = failedMessages.get(key);

        long processedCount = processed != null ? processed.get() : 0;
        long failedCount = failed != null ? failed.get() : 0;

        double errorRate = processedCount > 0 ? (double) failedCount / processedCount : 0.0;

        return new ConsumerHealth(
                topic.trim(),
                processedCount,
                failedCount,
                errorRate,
                errorRate < errorRateThreshold
        );
    }

    /**
     * Health check for consumer metrics with default threshold
     */
    public ConsumerHealth getConsumerHealth(String topic) {
        return getConsumerHealth(topic, DEFAULT_ERROR_RATE_THRESHOLD);
    }

    /**
     * Get health status for all monitored topics
     */
    public java.util.Map<String, ConsumerHealth> getAllConsumerHealth() {
        java.util.Map<String, ConsumerHealth> healthMap = new java.util.HashMap<>();

        processedMessages.keySet().forEach(key -> {
            if (key.startsWith("topic.")) {
                String topic = key.substring(6); // Remove "topic." prefix
                healthMap.put(topic, getConsumerHealth(topic));
            }
        });

        return healthMap;
    }

    /**
     * Reset metrics for a specific topic (useful for testing or maintenance)
     */
    public void resetMetrics(String topic) {
        if (topic == null || topic.trim().isEmpty()) {
            logger.warn("Cannot reset metrics for null or empty topic");
            return;
        }

        String key = "topic." + topic.trim();

        AtomicLong processed = processedMessages.remove(key);
        AtomicLong failed = failedMessages.remove(key);
        Timer timer = processingTimers.remove(key);

        // Remove lag metrics for all partitions of this topic
        consumerLag.entrySet().removeIf(entry -> entry.getKey().startsWith(topic.trim() + "."));

        // Remove retry counters for this topic
        retryCounters.entrySet().removeIf(entry -> entry.getKey().startsWith(topic.trim() + "."));

        logger.info("Reset metrics for topic: {}", topic.trim());
    }

    /**
     * Get current consumer lag for a specific topic and partition
     */
    public long getCurrentLag(String topic, int partition) {
        if (topic == null || topic.trim().isEmpty() || partition < 0) {
            return -1;
        }

        String key = topic.trim() + "." + partition;
        AtomicLong lag = consumerLag.get(key);
        return lag != null ? lag.get() : 0;
    }

    /**
     * Check if a topic is being monitored
     */
    public boolean isTopicMonitored(String topic) {
        if (topic == null || topic.trim().isEmpty()) {
            return false;
        }

        String key = "topic." + topic.trim();
        return processedMessages.containsKey(key);
    }

    /**
     * Enhanced Consumer health data class with timestamp and additional metrics
     */
    public static class ConsumerHealth {
        private final String topic;
        private final long processedMessages;
        private final long failedMessages;
        private final double errorRate;
        private final boolean healthy;
        private final long timestamp;

        public ConsumerHealth(String topic, long processedMessages, long failedMessages,
                            double errorRate, boolean healthy) {
            this.topic = topic;
            this.processedMessages = processedMessages;
            this.failedMessages = failedMessages;
            this.errorRate = errorRate;
            this.healthy = healthy;
            this.timestamp = System.currentTimeMillis();
        }

        // Getters
        public String getTopic() { return topic; }
        public long getProcessedMessages() { return processedMessages; }
        public long getFailedMessages() { return failedMessages; }
        public double getErrorRate() { return errorRate; }
        public boolean isHealthy() { return healthy; }
        public long getTimestamp() { return timestamp; }

        /**
         * Get success rate as percentage
         */
        public double getSuccessRate() {
            return processedMessages > 0 ?
                ((double) (processedMessages - failedMessages) / processedMessages) * 100.0 : 100.0;
        }

        /**
         * Get health status as string
         */
        public String getHealthStatus() {
            return healthy ? "HEALTHY" : "UNHEALTHY";
        }

        @Override
        public String toString() {
            return String.format("ConsumerHealth{topic='%s', processed=%d, failed=%d, errorRate=%.2f%%, healthy=%s, timestamp=%d}",
                    topic, processedMessages, failedMessages, errorRate * 100, healthy, timestamp);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            ConsumerHealth that = (ConsumerHealth) o;
            return processedMessages == that.processedMessages &&
                   failedMessages == that.failedMessages &&
                   Double.compare(that.errorRate, errorRate) == 0 &&
                   healthy == that.healthy &&
                   java.util.Objects.equals(topic, that.topic);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(topic, processedMessages, failedMessages, errorRate, healthy);
        }
    }
}
