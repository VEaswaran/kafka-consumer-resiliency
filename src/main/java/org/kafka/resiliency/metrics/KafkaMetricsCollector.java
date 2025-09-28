package org.kafka.resiliency.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.Tag;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Comprehensive metrics collector for Kafka Consumer Resiliency Library
 * Implements enterprise-grade observability patterns from AWS CloudWatch,
 * Google Cloud Monitoring, and Datadog for production monitoring
 */
@Component
public class KafkaMetricsCollector {

    private final MeterRegistry meterRegistry;

    // Metric names following industry standards
    private static final String METRIC_PREFIX = "kcr.kafka";

    // Processing metrics
    private final Timer processingTimer;
    private final Counter messagesProcessed;
    private final Counter processingErrors;

    // Retry metrics
    private final Counter retryAttempts;
    private final Counter retrySuccess;
    private final Counter retryFailures;
    private final Counter nonRetryableExceptions;

    // Circuit breaker metrics
    private final Counter circuitBreakerStateChanges;
    private final Counter circuitBreakerFailures;

    // Auto-scaling metrics
    private final Counter scalingActions;

    // Dead letter metrics
    private final Counter deadLetterMessages;
    private final Counter deadLetterSuccess;
    private final Counter deadLetterFailures;

    // Health check metrics
    private final Counter healthChecks;

    // Backpressure metrics
    private final Counter backpressurePermitsAcquired;
    private final Counter backpressurePermitsRejected;

    // Topic-specific metrics storage
    private final ConcurrentHashMap<String, AtomicLong> topicProcessingCounts;
    private final ConcurrentHashMap<String, AtomicLong> topicErrorCounts;
    private final ConcurrentHashMap<String, AtomicInteger> topicThreadCounts;

    // Memory gauges (avoid repeated registration)
    private final AtomicLong usedMemoryGauge = new AtomicLong();
    private final AtomicLong maxMemoryGauge = new AtomicLong();
    private final AtomicLong memoryUsagePctTimes1000 = new AtomicLong(); // store percentage * 1000 to keep precision

    // Topic lag & rate gauges
    private final ConcurrentHashMap<String, AtomicLong> topicLagGauges = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> topicRateGauges = new ConcurrentHashMap<>(); // messages/sec * 1000

    public KafkaMetricsCollector(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;

        // Initialize processing metrics with histogram/percentiles
        this.processingTimer = Timer.builder(METRIC_PREFIX + ".processing.time")
            .description("Time taken to process messages")
            .publishPercentiles(0.5, 0.95, 0.99)
            .sla(java.time.Duration.ofMillis(50), java.time.Duration.ofMillis(100), java.time.Duration.ofMillis(500))
            .register(meterRegistry);

        this.messagesProcessed = Counter.builder(METRIC_PREFIX + ".messages.processed")
            .description("Total number of messages processed")
            .register(meterRegistry);

        this.processingErrors = Counter.builder(METRIC_PREFIX + ".processing.errors")
            .description("Total number of processing errors")
            .register(meterRegistry);

        // Initialize retry metrics
        this.retryAttempts = Counter.builder(METRIC_PREFIX + ".retry.attempts")
            .description("Total number of retry attempts")
            .register(meterRegistry);

        this.retrySuccess = Counter.builder(METRIC_PREFIX + ".retry.success")
            .description("Total number of successful retries")
            .register(meterRegistry);

        this.retryFailures = Counter.builder(METRIC_PREFIX + ".retry.failures")
            .description("Total number of failed retries")
            .register(meterRegistry);

        this.nonRetryableExceptions = Counter.builder(METRIC_PREFIX + ".exceptions.non_retryable")
            .description("Total number of non-retryable exceptions")
            .register(meterRegistry);

        // Initialize circuit breaker metrics
        this.circuitBreakerStateChanges = Counter.builder(METRIC_PREFIX + ".circuit_breaker.state_changes")
            .description("Total number of circuit breaker state changes")
            .register(meterRegistry);

        this.circuitBreakerFailures = Counter.builder(METRIC_PREFIX + ".circuit_breaker.failures")
            .description("Total number of circuit breaker failures")
            .register(meterRegistry);

        // Initialize auto-scaling metrics
        this.scalingActions = Counter.builder(METRIC_PREFIX + ".scaling.actions")
            .description("Total number of auto-scaling actions")
            .register(meterRegistry);

        // Initialize dead letter metrics
        this.deadLetterMessages = Counter.builder(METRIC_PREFIX + ".dead_letter.messages")
            .description("Total number of messages sent to dead letter queue")
            .register(meterRegistry);

        this.deadLetterSuccess = Counter.builder(METRIC_PREFIX + ".dead_letter.success")
            .description("Total number of successful dead letter sends")
            .register(meterRegistry);

        this.deadLetterFailures = Counter.builder(METRIC_PREFIX + ".dead_letter.failures")
            .description("Total number of failed dead letter sends")
            .register(meterRegistry);

        // Initialize health check metrics
        this.healthChecks = Counter.builder(METRIC_PREFIX + ".health_checks")
            .description("Total number of health checks performed")
            .register(meterRegistry);

        // Initialize backpressure metrics
        this.backpressurePermitsAcquired = Counter.builder(METRIC_PREFIX + ".backpressure.permits.acquired")
            .description("Total number of backpressure processing permits acquired")
            .register(meterRegistry);
        this.backpressurePermitsRejected = Counter.builder(METRIC_PREFIX + ".backpressure.permits.rejected")
            .description("Total number of backpressure processing permit rejections")
            .register(meterRegistry);

        // Initialize topic-specific storage
        this.topicProcessingCounts = new ConcurrentHashMap<>();
        this.topicErrorCounts = new ConcurrentHashMap<>();
        this.topicThreadCounts = new ConcurrentHashMap<>();

        // Register current thread count gauge
        Gauge.builder(METRIC_PREFIX + ".threads.current", this, c -> c.getTotalThreadCount())
            .description("Current number of consumer threads")
            .register(meterRegistry);

        // Register memory gauges once
        Gauge.builder(METRIC_PREFIX + ".memory.used", usedMemoryGauge, AtomicLong::get)
            .description("Used JVM memory bytes")
            .baseUnit("bytes")
            .register(meterRegistry);
        Gauge.builder(METRIC_PREFIX + ".memory.max", maxMemoryGauge, AtomicLong::get)
            .description("Max JVM memory bytes")
            .baseUnit("bytes")
            .register(meterRegistry);
        Gauge.builder(METRIC_PREFIX + ".memory.usage_pct", memoryUsagePctTimes1000, v -> v.get() / 1000.0)
            .description("Memory usage percentage")
            .baseUnit("percent")
            .register(meterRegistry);
    }

    /**
     * Start a processing timer
     */
    public Timer.Sample startProcessingTimer() {
        return Timer.start(meterRegistry);
    }

    /**
     * Record a successfully processed message
     */
    public void recordMessageProcessed(String topicName, Timer.Sample sample) {
        sample.stop(processingTimer);
        messagesProcessed.increment();

        // Record topic-specific metrics
        AtomicLong count = topicProcessingCounts.computeIfAbsent(topicName, k -> {
            AtomicLong atomicCount = new AtomicLong(0);
            meterRegistry.gauge(METRIC_PREFIX + ".messages.processed",
                Collections.singletonList(Tag.of("topic", topicName)), atomicCount, AtomicLong::get);
            return atomicCount;
        });
        count.incrementAndGet();
    }

    // Helper to record failure while stopping the sample
    public void recordMessageProcessingFailure(String topicName, Timer.Sample sample, String errorType) {
        if (sample != null) {
            sample.stop(processingTimer);
        }
        recordProcessingError(topicName, errorType);
    }

    /**
     * Record a processing error
     */
    public void recordProcessingError(String topicName, String errorType) {
        processingErrors.increment();

        Counter.builder(METRIC_PREFIX + ".processing.errors")
            .tag("topic", topicName)
            .tag("error_type", errorType)
            .register(meterRegistry)
            .increment();

        // Record topic-specific error metrics
        AtomicLong errorCount = topicErrorCounts.computeIfAbsent(topicName, k -> {
            AtomicLong atomicCount = new AtomicLong(0);
            meterRegistry.gauge(METRIC_PREFIX + ".errors",
                Collections.singletonList(Tag.of("topic", topicName)), atomicCount, AtomicLong::get);
            return atomicCount;
        });
        errorCount.incrementAndGet();
    }

    /**
     * Record a retry attempt
     */
    public void recordRetryAttempt(String topicName, int attemptNumber, String errorType) {
        retryAttempts.increment();

        Counter.builder(METRIC_PREFIX + ".retry.attempts")
            .tag("topic", topicName)
            .tag("attempt", String.valueOf(attemptNumber))
            .tag("error_type", errorType)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record a successful retry
     */
    public void recordRetrySuccess(String topicName, int attemptNumber) {
        retrySuccess.increment();

        Counter.builder(METRIC_PREFIX + ".retry.success")
            .tag("topic", topicName)
            .tag("attempt", String.valueOf(attemptNumber))
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record a failed retry
     */
    public void recordRetryFailure(String topicName, int attemptNumber, String errorType) {
        retryFailures.increment();

        Counter.builder(METRIC_PREFIX + ".retry.failures")
            .tag("topic", topicName)
            .tag("attempt", String.valueOf(attemptNumber))
            .tag("error_type", errorType)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record a non-retryable exception
     */
    public void recordNonRetryableException(String topicName, String exceptionType) {
        nonRetryableExceptions.increment();

        Counter.builder(METRIC_PREFIX + ".exceptions.non_retryable")
            .tag("topic", topicName)
            .tag("exception_type", exceptionType)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record circuit breaker state change
     */
    public void recordCircuitBreakerStateChange(String topicName, String fromState, String toState) {
        circuitBreakerStateChanges.increment();

        Counter.builder(METRIC_PREFIX + ".circuit_breaker.state_changes")
            .tag("topic", topicName)
            .tag("from_state", fromState)
            .tag("to_state", toState)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record circuit breaker failure
     */
    public void recordCircuitBreakerFailure(String topicName, String reason) {
        circuitBreakerFailures.increment();

        Counter.builder(METRIC_PREFIX + ".circuit_breaker.failures")
            .tag("topic", topicName)
            .tag("reason", reason)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record scaling action
     */
    public void recordScalingAction(String topicName, String action, int fromThreads, int toThreads) {
        scalingActions.increment();

        Counter.builder(METRIC_PREFIX + ".scaling.actions")
            .tag("topic", topicName)
            .tag("action", action)
            .tag("from_threads", String.valueOf(fromThreads))
            .tag("to_threads", String.valueOf(toThreads))
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record dead letter message
     */
    public void recordDeadLetterMessage(String topicName, String reason) {
        deadLetterMessages.increment();

        Counter.builder(METRIC_PREFIX + ".dead_letter.messages")
            .tag("topic", topicName)
            .tag("reason", reason)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record successful dead letter send
     */
    public void recordDeadLetterSuccess(String topicName) {
        deadLetterSuccess.increment();

        Counter.builder(METRIC_PREFIX + ".dead_letter.success")
            .tag("topic", topicName)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record failed dead letter send
     */
    public void recordDeadLetterFailure(String topicName, String errorType) {
        deadLetterFailures.increment();

        Counter.builder(METRIC_PREFIX + ".dead_letter.failures")
            .tag("topic", topicName)
            .tag("error_type", errorType)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record health check
     */
    public void recordHealthCheck(String topicName, boolean healthy) {
        healthChecks.increment();

        Counter.builder(METRIC_PREFIX + ".health_checks")
            .tag("topic", topicName)
            .tag("status", healthy ? "healthy" : "unhealthy")
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record backpressure permit acquired
     */
    public void recordBackpressurePermitAcquired(String topicName) {
        backpressurePermitsAcquired.increment();
        Counter.builder(METRIC_PREFIX + ".backpressure.permits.acquired")
            .tag("topic", topicName)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Record backpressure permit rejected
     */
    public void recordBackpressurePermitRejected(String topicName, String reason) {
        backpressurePermitsRejected.increment();
        Counter.builder(METRIC_PREFIX + ".backpressure.permits.rejected")
            .tag("topic", topicName)
            .tag("reason", reason)
            .register(meterRegistry)
            .increment();
    }

    /**
     * Update thread count for a topic
     */
    public void updateThreadCount(String topicName, int threadCount) {
        AtomicInteger count = topicThreadCounts.computeIfAbsent(topicName, k -> {
            AtomicInteger atomicCount = new AtomicInteger(0);
            meterRegistry.gauge(METRIC_PREFIX + ".threads.topic",
                Collections.singletonList(Tag.of("topic", topicName)), atomicCount, AtomicInteger::get);
            return atomicCount;
        });
        count.set(threadCount);
    }

    /**
     * Record message lag for a topic
     */
    public void recordMessageLag(String topicName, long lagMessages) {
        AtomicLong lag = topicLagGauges.computeIfAbsent(topicName, t -> {
            AtomicLong val = new AtomicLong();
            Gauge.builder(METRIC_PREFIX + ".lag.messages", val, AtomicLong::get)
                .description("Current consumer lag in messages")
                .tag("topic", topicName)
                .register(meterRegistry);
            return val;
        });
        lag.set(lagMessages);
    }

    /**
     * Record processing rate for a topic
     */
    public void recordProcessingRate(String topicName, double messagesPerSecond) {
        AtomicLong rate = topicRateGauges.computeIfAbsent(topicName, t -> {
            AtomicLong val = new AtomicLong();
            Gauge.builder(METRIC_PREFIX + ".processing.rate", val, v -> v.get() / 1000.0)
                .description("Processing rate messages/sec")
                .tag("topic", topicName)
                .register(meterRegistry);
            return val;
        });
        rate.set((long)(messagesPerSecond * 1000));
    }

    /**
     * Record memory usage
     */
    public void recordMemoryUsage(long usedMemory, long maxMemory) {
        usedMemoryGauge.set(usedMemory);
        maxMemoryGauge.set(maxMemory);
        double pct = maxMemory > 0 ? (double) usedMemory / maxMemory * 100.0 : 0.0;
        memoryUsagePctTimes1000.set((long)(pct * 1000));
    }

    /**
     * Record connection status
     */
    public void recordConnectionStatus(String topicName, boolean connected) {
        meterRegistry.gauge(METRIC_PREFIX + ".connection.status",
            Collections.singletonList(Tag.of("topic", topicName)), connected ? 1 : 0);
    }

    /**
     * Get total thread count across all topics
     */
    private double getTotalThreadCount() {
        return topicThreadCounts.values().stream()
            .mapToInt(AtomicInteger::get)
            .sum();
    }

    /**
     * Get metrics summary for a topic
     */
    public TopicMetricsSummary getTopicMetrics(String topicName) {
        return new TopicMetricsSummary(
            topicName,
            topicProcessingCounts.getOrDefault(topicName, new AtomicLong(0)).get(),
            topicErrorCounts.getOrDefault(topicName, new AtomicLong(0)).get(),
            topicThreadCounts.getOrDefault(topicName, new AtomicInteger(0)).get()
        );
    }

    /**
     * Clear metrics for a topic (useful for testing or cleanup)
     */
    public void clearTopicMetrics(String topicName) {
        topicProcessingCounts.remove(topicName);
        topicErrorCounts.remove(topicName);
        topicThreadCounts.remove(topicName);
    }

    /**
     * Get total messages processed across all topics
     */
    public double getTotalMessagesProcessed() {
        return messagesProcessed.count();
    }

    /**
     * Get total processing errors across all topics
     */
    public double getTotalProcessingErrors() {
        return processingErrors.count();
    }

    /**
     * Get total retry attempts
     */
    public double getTotalRetryAttempts() {
        return retryAttempts.count();
    }

    /**
     * Get processing timer for throughput calculations
     */
    public Timer getProcessingTimer() {
        return processingTimer;
    }

    /**
     * Get messages processed counter
     */
    public Counter getMessagesProcessedCounter() {
        return messagesProcessed;
    }

    /**
     * Get processing errors counter
     */
    public Counter getProcessingErrorsCounter() {
        return processingErrors;
    }

    /**
     * Get retry attempts counter
     */
    public Counter getRetryAttemptsCounter() {
        return retryAttempts;
    }

    /**
     * Inner class for topic metrics summary
     */
    public static class TopicMetricsSummary {
        private final String topicName;
        private final long processedMessages;
        private final long errorCount;
        private final int threadCount;

        public TopicMetricsSummary(String topicName, long processedMessages, long errorCount, int threadCount) {
            this.topicName = topicName;
            this.processedMessages = processedMessages;
            this.errorCount = errorCount;
            this.threadCount = threadCount;
        }

        // Getters
        public String getTopicName() { return topicName; }
        public long getProcessedMessages() { return processedMessages; }
        public long getErrorCount() { return errorCount; }
        public int getThreadCount() { return threadCount; }
        public double getErrorRate() {
            return processedMessages > 0 ? (double) errorCount / processedMessages : 0.0;
        }
    }
}
