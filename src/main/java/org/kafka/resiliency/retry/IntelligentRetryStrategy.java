package org.kafka.resiliency.retry;

import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;

/**
 * Intelligent retry strategy implementing patterns from AWS SQS, Google Cloud Pub/Sub,
 * OpenAI API, and Netflix Hystrix for world-class retry handling
 */
public class IntelligentRetryStrategy {

    private static final Logger logger = LoggerFactory.getLogger(IntelligentRetryStrategy.class);

    // Non-retractable exceptions (following AWS SQS and Google patterns)
    private static final Set<Class<? extends Exception>> NON_RETRYABLE_EXCEPTIONS = Set.of(
        IllegalArgumentException.class,
        SecurityException.class,
        NullPointerException.class
    );

    // Transient exceptions that should always be retried (AWS/Google patterns)
    private static final Set<Class<? extends Exception>> RETRYABLE_EXCEPTIONS = Set.of(
        java.net.SocketTimeoutException.class,
        java.net.ConnectException.class,
        java.io.IOException.class,
        org.apache.kafka.common.errors.TimeoutException.class,
        org.apache.kafka.common.errors.NotLeaderOrFollowerException.class, // Updated from deprecated NotLeaderForPartitionException
        org.apache.kafka.common.errors.LeaderNotAvailableException.class,
        org.apache.kafka.common.errors.NetworkException.class
    );

    private final KafkaResiliencyProperties properties;
    private final KafkaMetricsCollector metricsCollector;
    private final ConcurrentHashMap<String, RetryAttemptHistory> retryHistory;

    public IntelligentRetryStrategy(KafkaResiliencyProperties properties,
                                   KafkaMetricsCollector metricsCollector) {
        this.properties = properties;
        this.metricsCollector = metricsCollector;
        this.retryHistory = new ConcurrentHashMap<>();

        logger.info("Intelligent Retry Strategy initialized - max attempts: {}, initial delay: {}, max delay: {}",
                   properties.getRetry().getMaxAttempts(),
                   properties.getRetry().getInitialDelay(),
                   properties.getRetry().getMaxDelay());
    }

    /**
     * Determine if an exception should be retried based on intelligent analysis
     */
    public boolean shouldRetry(Exception exception, int attemptNumber) {
        // Check if we've exceeded max attempts
        if (attemptNumber >= properties.getRetry().getMaxAttempts()) {
            logger.debug("Max retry attempts exceeded: {} >= {}", attemptNumber, properties.getRetry().getMaxAttempts());
            return false;
        }

        // Check explicit non-retryable exceptions first
        if (isNonRetryableException(exception)) {
            logger.debug("Non-retryable exception detected: {}", exception.getClass().getSimpleName());
            return false;
        }

        // Check explicit retryable exceptions
        if (isRetryableException(exception)) {
            logger.debug("Retryable exception detected: {}", exception.getClass().getSimpleName());
            return true;
        }

        // Check configured patterns
        if (matchesConfiguredPatterns(exception)) {
            return true;
        }

        // Default behavior: retry for most exceptions except clear business logic errors
        boolean shouldRetry = !isBusinessLogicException(exception);
        logger.debug("Default retry decision for {}: {}", exception.getClass().getSimpleName(), shouldRetry);

        return shouldRetry;
    }

    /**
     * Calculate retry delay using exponential backoff with jitter (AWS/Google pattern)
     */
    public Duration calculateRetryDelay(int attemptNumber) {
        if (attemptNumber <= 0) {
            return Duration.ZERO;
        }

        // Base exponential backoff calculation
        long baseDelayMs = properties.getRetry().getInitialDelay().toMillis();
        double multiplier = properties.getRetry().getMultiplier();

        // Calculate exponential delay: initialDelay * (multiplier ^ (attemptNumber - 1))
        long exponentialDelay = (long) (baseDelayMs * Math.pow(multiplier, attemptNumber - 1));

        // Apply maximum delay cap
        long cappedDelay = Math.min(exponentialDelay, properties.getRetry().getMaxDelay().toMillis());

        // Add jitter if enabled (AWS style: ±25% random variation)
        long finalDelay = cappedDelay;
        if (properties.getRetry().isEnableJitter()) {
            double jitterFactor = 0.75 + (ThreadLocalRandom.current().nextDouble() * 0.5); // 0.75 to 1.25
            finalDelay = (long) (cappedDelay * jitterFactor);
        }

        Duration delay = Duration.ofMillis(finalDelay);
        logger.debug("Calculated retry delay for attempt {}: {}ms (base: {}ms, exponential: {}ms, capped: {}ms)",
                    attemptNumber, finalDelay, baseDelayMs, exponentialDelay, cappedDelay);

        return delay;
    }

    /**
     * Record retry attempt for analysis and optimization
     */
    public void recordRetryAttempt(String topicName, int attemptNumber, Exception exception) {
        RetryAttemptHistory history = retryHistory.computeIfAbsent(topicName,
            k -> new RetryAttemptHistory(topicName));

        history.recordAttempt(attemptNumber, exception);

        // Record metrics
        metricsCollector.recordRetryAttempt(topicName, attemptNumber, exception.getClass().getSimpleName());

        logger.debug("Recorded retry attempt for topic {}: attempt {}, exception: {}",
                    topicName, attemptNumber, exception.getClass().getSimpleName());
    }

    /**
     * Record successful retry for optimization
     */
    public void recordRetrySuccess(String topicName, int attemptNumber) {
        RetryAttemptHistory history = retryHistory.get(topicName);
        if (history != null) {
            history.recordSuccess(attemptNumber);
        }

        // Record metrics
        metricsCollector.recordRetrySuccess(topicName, attemptNumber);

        logger.debug("Recorded successful retry for topic {}: attempt {}", topicName, attemptNumber);
    }

    /**
     * Get retry statistics for a topic
     */
    public RetryStats getRetryStats(String topicName) {
        RetryAttemptHistory history = retryHistory.get(topicName);
        return history != null ? history.getStats() : new RetryStats(topicName);
    }

    private boolean isNonRetryableException(Exception exception) {
        // Check exact class matches
        if (NON_RETRYABLE_EXCEPTIONS.contains(exception.getClass())) {
            return true;
        }

        // Check configured non-retryable patterns
        for (String pattern : properties.getRetry().getNonRetryableExceptions()) {
            if (Pattern.matches(pattern, exception.getClass().getName())) {
                return true;
            }
        }

        return false;
    }

    private boolean isRetryableException(Exception exception) {
        // Check exact class matches
        if (RETRYABLE_EXCEPTIONS.contains(exception.getClass())) {
            return true;
        }

        // Check configured retryable patterns
        for (String pattern : properties.getRetry().getRetryableExceptions()) {
            if (Pattern.matches(pattern, exception.getClass().getName())) {
                return true;
            }
        }

        return false;
    }

    private boolean matchesConfiguredPatterns(Exception exception) {
        String exceptionName = exception.getClass().getName();

        // Check retryable patterns
        for (String pattern : properties.getRetry().getRetryableExceptions()) {
            if (Pattern.matches(pattern, exceptionName)) {
                return true;
            }
        }

        // Check non-retryable patterns
        for (String pattern : properties.getRetry().getNonRetryableExceptions()) {
            if (Pattern.matches(pattern, exceptionName)) {
                return false;
            }
        }

        return false;
    }

    private boolean isBusinessLogicException(Exception exception) {
        String className = exception.getClass().getSimpleName().toLowerCase();
        String message = exception.getMessage() != null ? exception.getMessage().toLowerCase() : "";

        // Common business logic exception indicators
        return className.contains("validation") ||
               className.contains("illegal") ||
               className.contains("invalid") ||
               className.contains("security") ||
               className.contains("authorization") ||
               className.contains("authentication") ||
               message.contains("invalid") ||
               message.contains("unauthorized") ||
               message.contains("forbidden");
    }

    /**
     * Retry attempt history for analytics and optimization
     */
    private static class RetryAttemptHistory {
        private final String topicName;
        private long totalAttempts;
        private long successfulRetries;
        private long failedRetries;
        private Instant lastAttemptTime;
        private Instant lastSuccessTime;
        private final ConcurrentHashMap<String, Long> exceptionCounts;

        public RetryAttemptHistory(String topicName) {
            this.topicName = topicName;
            this.totalAttempts = 0;
            this.successfulRetries = 0;
            this.failedRetries = 0;
            this.exceptionCounts = new ConcurrentHashMap<>();
        }

        public synchronized void recordAttempt(int attemptNumber, Exception exception) {
            totalAttempts++;
            lastAttemptTime = Instant.now();

            String exceptionType = exception.getClass().getSimpleName();
            exceptionCounts.merge(exceptionType, 1L, Long::sum);
        }

        public synchronized void recordSuccess(int attemptNumber) {
            successfulRetries++;
            lastSuccessTime = Instant.now();
        }

        public synchronized void recordFailure() {
            failedRetries++;
        }

        public synchronized RetryStats getStats() {
            double successRate = totalAttempts > 0 ? (double) successfulRetries / totalAttempts * 100.0 : 0.0;

            return new RetryStats(
                topicName,
                totalAttempts,
                successfulRetries,
                failedRetries,
                successRate,
                lastAttemptTime,
                lastSuccessTime,
                new ConcurrentHashMap<>(exceptionCounts)
            );
        }
    }

    /**
     * Retry statistics for monitoring and optimization
     */
    public static class RetryStats {
        private final String topicName;
        private final long totalAttempts;
        private final long successfulRetries;
        private final long failedRetries;
        private final double successRate;
        private final Instant lastAttemptTime;
        private final Instant lastSuccessTime;
        private final ConcurrentHashMap<String, Long> exceptionCounts;

        public RetryStats(String topicName) {
            this(topicName, 0, 0, 0, 0.0, null, null, new ConcurrentHashMap<>());
        }

        public RetryStats(String topicName, long totalAttempts, long successfulRetries,
                         long failedRetries, double successRate, Instant lastAttemptTime,
                         Instant lastSuccessTime, ConcurrentHashMap<String, Long> exceptionCounts) {
            this.topicName = topicName;
            this.totalAttempts = totalAttempts;
            this.successfulRetries = successfulRetries;
            this.failedRetries = failedRetries;
            this.successRate = successRate;
            this.lastAttemptTime = lastAttemptTime;
            this.lastSuccessTime = lastSuccessTime;
            this.exceptionCounts = exceptionCounts;
        }

        // Getters
        public String getTopicName() { return topicName; }
        public long getTotalAttempts() { return totalAttempts; }
        public long getSuccessfulRetries() { return successfulRetries; }
        public long getFailedRetries() { return failedRetries; }
        public double getSuccessRate() { return successRate; }
        public Instant getLastAttemptTime() { return lastAttemptTime; }
        public Instant getLastSuccessTime() { return lastSuccessTime; }
        public ConcurrentHashMap<String, Long> getExceptionCounts() { return exceptionCounts; }

        @Override
        public String toString() {
            return String.format("RetryStats{topic='%s', total=%d, success=%d, failed=%d, rate=%.2f%%}",
                               topicName, totalAttempts, successfulRetries, failedRetries, successRate);
        }
    }
}
