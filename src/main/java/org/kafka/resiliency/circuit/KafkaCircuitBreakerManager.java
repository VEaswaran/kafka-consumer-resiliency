package org.kafka.resiliency.circuit;

import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Circuit breaker manager implementing Netflix Hystrix patterns
 * for Kafka consumer fault tolerance and system protection
 */
public class KafkaCircuitBreakerManager {

    private static final Logger logger = LoggerFactory.getLogger(KafkaCircuitBreakerManager.class);

    private final KafkaResiliencyProperties properties;
    private final KafkaMetricsCollector metricsCollector;
    private final ConcurrentHashMap<String, CircuitBreakerState> circuitBreakers;

    // Fixed constructor to properly inject metrics collector
    public KafkaCircuitBreakerManager(KafkaResiliencyProperties properties, KafkaMetricsCollector kafkaMetricsCollector) {
        this.properties = properties;
        this.metricsCollector = kafkaMetricsCollector;
        this.circuitBreakers = new ConcurrentHashMap<>();

        logger.info("Circuit Breaker Manager initialized - failure threshold: {}%, timeout: {}s, min calls: {}",
                   properties.getCircuitBreaker().getFailureRateThreshold(),
                   properties.getCircuitBreaker().getTimeout().toSeconds(),
                   properties.getCircuitBreaker().getMinimumNumberOfCalls());
    }

    /**
     * Check if circuit is closed (allowing traffic)
     */
    public boolean isCircuitClosed(String topicName) {
        CircuitBreakerState state = getOrCreateCircuitBreaker(topicName);
        return state.isCircuitClosed();
    }

    /**
     * Record a successful operation
     */
    public void recordSuccess(String topicName) {
        CircuitBreakerState state = getOrCreateCircuitBreaker(topicName);
        state.recordSuccess();
    }

    /**
     * Record a failed operation
     */
    public void recordFailure(String topicName, Exception exception) {
        CircuitBreakerState state = getOrCreateCircuitBreaker(topicName);
        state.recordFailure(exception);

        // Record metrics
        metricsCollector.recordCircuitBreakerFailure(topicName, exception.getClass().getSimpleName());
    }

    /**
     * Get or create circuit breaker state for a topic
     */
    private CircuitBreakerState getOrCreateCircuitBreaker(String topicName) {
        return circuitBreakers.computeIfAbsent(topicName,
            k -> new CircuitBreakerState(topicName, properties, metricsCollector));
    }

    /**
     * Get current state of circuit breaker for a topic
     */
    public CircuitState getCircuitState(String topicName) {
        CircuitBreakerState state = circuitBreakers.get(topicName);
        return state != null ? state.getCurrentState() : CircuitState.CLOSED;
    }

    /**
     * Force circuit breaker to open state
     */
    public void openCircuit(String topicName, String reason) {
        CircuitBreakerState state = getOrCreateCircuitBreaker(topicName);
        state.forceOpen(reason);
    }

    /**
     * Force circuit breaker to closed state
     */
    public void closeCircuit(String topicName, String reason) {
        CircuitBreakerState state = getOrCreateCircuitBreaker(topicName);
        state.forceClosed(reason);
    }

    /**
     * Get circuit breaker statistics
     */
    public CircuitBreakerStats getStats(String topicName) {
        CircuitBreakerState state = circuitBreakers.get(topicName);
        return state != null ? state.getStats() : new CircuitBreakerStats();
    }

    /**
     * Get all circuit breakers with their current states
     * Used by AI agents for system-wide analysis
     */
    public java.util.Map<String, Object> getAllCircuitBreakers() {
        java.util.Map<String, Object> allCircuitBreakers = new java.util.HashMap<>();

        for (java.util.Map.Entry<String, CircuitBreakerState> entry : circuitBreakers.entrySet()) {
            String topicName = entry.getKey();
            CircuitBreakerState state = entry.getValue();

            java.util.Map<String, Object> circuitBreakerInfo = new java.util.HashMap<>();
            circuitBreakerInfo.put("state", state.getCurrentState().name());
            circuitBreakerInfo.put("stats", state.getStats());
            circuitBreakerInfo.put("topic", topicName);

            allCircuitBreakers.put(topicName, circuitBreakerInfo);
        }

        return allCircuitBreakers;
    }

    /**
     * Circuit breaker states following Netflix Hystrix pattern
     */
    public enum CircuitState {
        CLOSED,    // Normal operation
        OPEN,      // Failing fast
        HALF_OPEN  // Testing if downstream is healthy
    }

    /**
     * Circuit breaker state management for each topic
     */
    private static class CircuitBreakerState {
        private final String topicName;
        private final KafkaResiliencyProperties properties;
        private final KafkaMetricsCollector metricsCollector;

        private volatile CircuitState currentState;
        private final AtomicLong lastFailureTime;
        private final AtomicLong lastSuccessTime;
        private final AtomicInteger failureCount;
        private final AtomicInteger successCount;
        private final AtomicInteger totalCalls;
        private final AtomicLong lastStateChangeTime;
        // Sliding window for recent call outcomes (1=failure,0=success)
        private final int slidingWindowSize;
        private final boolean[] window;
        private final AtomicInteger windowIndex;
        private final AtomicInteger windowCount; // number of populated entries (<= size)
        private final AtomicInteger windowFailureCount;
        private final AtomicInteger halfOpenRemainingCalls;
        private final AtomicInteger halfOpenSuccessCount;
        private final int halfOpenMaxCalls; // cache for fast access

        public CircuitBreakerState(String topicName, KafkaResiliencyProperties properties,
                                 KafkaMetricsCollector metricsCollector) {
            this.topicName = topicName;
            this.properties = properties;
            this.metricsCollector = metricsCollector;
            this.currentState = CircuitState.CLOSED;
            this.lastFailureTime = new AtomicLong(0);
            this.lastSuccessTime = new AtomicLong(0);
            this.failureCount = new AtomicInteger(0);
            this.successCount = new AtomicInteger(0);
            this.totalCalls = new AtomicInteger(0);
            this.lastStateChangeTime = new AtomicLong(System.currentTimeMillis());
            this.slidingWindowSize = properties.getCircuitBreaker().getSlidingWindowSize();
            this.window = new boolean[this.slidingWindowSize];
            this.windowIndex = new AtomicInteger(0);
            this.windowCount = new AtomicInteger(0);
            this.windowFailureCount = new AtomicInteger(0);
            this.halfOpenRemainingCalls = new AtomicInteger(0);
            this.halfOpenSuccessCount = new AtomicInteger(0);
            this.halfOpenMaxCalls = properties.getCircuitBreaker().getHalfOpenMaxCalls();
        }

        public boolean isCircuitClosed() {
            switch (currentState) {
                case CLOSED:
                    return true;
                case OPEN:
                    long timeSinceOpen = System.currentTimeMillis() - lastStateChangeTime.get();
                    if (timeSinceOpen >= properties.getCircuitBreaker().getTimeout().toMillis()) {
                        transitionTo(CircuitState.HALF_OPEN, "Timeout period expired");
                        return tryAcquireHalfOpenPermit();
                    }
                    return false;
                case HALF_OPEN:
                    return tryAcquireHalfOpenPermit();
                default:
                    return false;
            }
        }

        private boolean tryAcquireHalfOpenPermit() {
            while (true) {
                int remaining = halfOpenRemainingCalls.get();
                if (remaining <= 0) return false;
                if (halfOpenRemainingCalls.compareAndSet(remaining, remaining - 1)) {
                    return true;
                }
            }
        }

        public void recordSuccess() {
            successCount.incrementAndGet();
            totalCalls.incrementAndGet();
            lastSuccessTime.set(System.currentTimeMillis());
            addWindowResult(false); // success

            switch (currentState) {
                case HALF_OPEN:
                    halfOpenSuccessCount.incrementAndGet();
                    completeHalfOpenIfEligible();
                    break;
                case OPEN:
                    logger.warn("Received success call when circuit is open for topic: {}", topicName);
                    break;
                case CLOSED:
                    if (shouldResetFailureCount()) {
                        failureCount.set(0);
                    }
                    break;
            }
        }

        public void recordFailure(Exception exception) {
            failureCount.incrementAndGet();
            totalCalls.incrementAndGet();
            lastFailureTime.set(System.currentTimeMillis());
            addWindowResult(true); // failure

            switch (currentState) {
                case CLOSED:
                    if (shouldOpenCircuit()) {
                        transitionTo(CircuitState.OPEN, "Failure threshold exceeded: " + getFailureRate() + "%");
                    }
                    break;
                case HALF_OPEN:
                    transitionTo(CircuitState.OPEN, "Failed call in half-open state");
                    break;
                case OPEN:
                    // already open
                    break;
            }
        }

        private void addWindowResult(boolean failure) {
            // Sliding window update (simple synchronized to ensure consistency)
            synchronized (window) {
                int idx = windowIndex.getAndUpdate(i -> (i + 1) % slidingWindowSize);
                boolean previousValid = windowCount.get() == slidingWindowSize;
                boolean prevValue = window[idx];
                window[idx] = failure;

                if (!previousValid) {
                    windowCount.incrementAndGet();
                    if (failure) windowFailureCount.incrementAndGet();
                } else {
                    // adjust failure count based on overwritten value
                    if (prevValue && !failure) {
                        windowFailureCount.decrementAndGet();
                    } else if (!prevValue && failure) {
                        windowFailureCount.incrementAndGet();
                    }
                }
            }
        }

        private boolean shouldOpenCircuit() {
            int minimumCalls = properties.getCircuitBreaker().getMinimumNumberOfCalls();
            int observed = windowCount.get();
            if (observed < minimumCalls) {
                return false;
            }
            double failureRate = getFailureRate();
            return failureRate >= properties.getCircuitBreaker().getFailureRateThreshold();
        }

        private double getFailureRate() {
            int observed = windowCount.get();
            if (observed == 0) return 0.0;
            int failures = windowFailureCount.get();
            return (double) failures / observed * 100.0;
        }

        private void completeHalfOpenIfEligible() {
            // Only attempt closure if no remaining permits.
            if (halfOpenRemainingCalls.get() == 0) {
                int successes = halfOpenSuccessCount.get();
                if (successes == halfOpenMaxCalls) {
                    transitionTo(CircuitState.CLOSED, "All half-open probe calls succeeded");
                    resetCounters();
                } else {
                    // Defensive: if remaining is 0 but successes less than expected, this implies a failure already triggered OPEN.
                    // Log at debug to surface anomalies without noise.
                    logger.debug("Half-open completion check: remaining=0 but successes {}/{} for topic {} (likely failure already handled)",
                                 successes, halfOpenMaxCalls, topicName);
                }
            }
        }

        private void transitionTo(CircuitState newState, String reason) {
            CircuitState oldState = this.currentState;
            this.currentState = newState;
            this.lastStateChangeTime.set(System.currentTimeMillis());

            if (newState == CircuitState.HALF_OPEN) {
                halfOpenRemainingCalls.set(halfOpenMaxCalls);
                halfOpenSuccessCount.set(0);
            } else if (newState == CircuitState.CLOSED) {
                halfOpenRemainingCalls.set(0);
                halfOpenSuccessCount.set(0);
            }

            logger.info("Circuit breaker state transition for topic {}: {} -> {} ({})", topicName, oldState, newState, reason);
            metricsCollector.recordCircuitBreakerStateChange(topicName, oldState.toString(), newState.toString());
        }

        private void resetCounters() {
            failureCount.set(0);
            successCount.set(0);
            totalCalls.set(0);
            // Reset sliding window
            synchronized (window) {
                for (int i = 0; i < slidingWindowSize; i++) window[i] = false;
                windowIndex.set(0);
                windowCount.set(0);
                windowFailureCount.set(0);
            }
        }

        // Add previously removed helper: determines when to clear cumulative failure count baseline
        private boolean shouldResetFailureCount() {
            long lastFailure = lastFailureTime.get();
            if (lastFailure == 0) return false; // no failures yet
            long elapsed = System.currentTimeMillis() - lastFailure;
            if (elapsed >= Duration.ofMinutes(1).toMillis() && successCount.get() > 0) {
                // Optionally also ensure recent window has low failures
                if (windowFailureCount.get() == 0) {
                    return true;
                }
            }
            return false;
        }

        public CircuitState getCurrentState() {
            return currentState;
        }

        public void forceOpen(String reason) {
            transitionTo(CircuitState.OPEN, "Forced open: " + reason);
        }

        public void forceClosed(String reason) {
            transitionTo(CircuitState.CLOSED, "Forced closed: " + reason);
            resetCounters();
        }

        public CircuitBreakerStats getStats() {
            return new CircuitBreakerStats(
                topicName,
                currentState,
                totalCalls.get(),
                failureCount.get(),
                successCount.get(),
                getFailureRate(),
                lastFailureTime.get(),
                lastSuccessTime.get(),
                lastStateChangeTime.get()
            );
        }
    }

    /**
     * Circuit breaker statistics for monitoring
     */
    public static class CircuitBreakerStats {
        private final String topicName;
        private final CircuitState state;
        private final int totalCalls;
        private final int failureCount;
        private final int successCount;
        private final double failureRate;
        private final long lastFailureTime;
        private final long lastSuccessTime;
        private final long lastStateChangeTime;

        public CircuitBreakerStats() {
            this("unknown", CircuitState.CLOSED, 0, 0, 0, 0.0, 0, 0, 0);
        }

        public CircuitBreakerStats(String topicName, CircuitState state, int totalCalls,
                                 int failureCount, int successCount, double failureRate,
                                 long lastFailureTime, long lastSuccessTime, long lastStateChangeTime) {
            this.topicName = topicName;
            this.state = state;
            this.totalCalls = totalCalls;
            this.failureCount = failureCount;
            this.successCount = successCount;
            this.failureRate = failureRate;
            this.lastFailureTime = lastFailureTime;
            this.lastSuccessTime = lastSuccessTime;
            this.lastStateChangeTime = lastStateChangeTime;
        }

        // Getters
        public String getTopicName() { return topicName; }
        public CircuitState getState() { return state; }
        public int getTotalCalls() { return totalCalls; }
        public int getFailureCount() { return failureCount; }
        public int getSuccessCount() { return successCount; }
        public double getFailureRate() { return failureRate; }
        public long getLastFailureTime() { return lastFailureTime; }
        public long getLastSuccessTime() { return lastSuccessTime; }
        public long getLastStateChangeTime() { return lastStateChangeTime; }

        @Override
        public String toString() {
            return String.format("CircuitBreakerStats{topic='%s', state=%s, total=%d, failures=%d, rate=%.2f%%}",
                               topicName, state, totalCalls, failureCount, failureRate);
        }
    }
}
