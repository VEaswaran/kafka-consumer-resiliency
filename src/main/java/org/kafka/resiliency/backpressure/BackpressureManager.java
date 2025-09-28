package org.kafka.resiliency.backpressure;

import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Backpressure manager to prevent system overload and ensure graceful degradation
 * Implements patterns from Reactive Streams, Netflix Hystrix, and AWS Lambda throttling
 */
public class BackpressureManager {

    private static final Logger logger = LoggerFactory.getLogger(BackpressureManager.class);

    private final KafkaResiliencyProperties properties;
    private final KafkaMetricsCollector metricsCollector;

    // Per-topic backpressure controls
    private final ConcurrentHashMap<String, TopicBackpressureState> topicStates;
    private final ConcurrentHashMap<String, Semaphore> processingPermits;

    // Global system monitoring
    private final AtomicLong totalProcessingTime;
    private final AtomicInteger activeProcessingCount;
    private final AtomicLong lastMemoryCheck;

    public BackpressureManager(KafkaResiliencyProperties properties,
                              KafkaMetricsCollector metricsCollector) {
        this.properties = properties;
        this.metricsCollector = metricsCollector;
        this.topicStates = new ConcurrentHashMap<>();
        this.processingPermits = new ConcurrentHashMap<>();
        this.totalProcessingTime = new AtomicLong(0);
        this.activeProcessingCount = new AtomicInteger(0);
        this.lastMemoryCheck = new AtomicLong(System.currentTimeMillis());
    }

    /**
     * Initialize backpressure controls for a topic
     */
    public void initializeTopic(String topicName, int maxConcurrentMessages) {
        topicStates.put(topicName, new TopicBackpressureState(topicName));
        processingPermits.put(topicName, new Semaphore(maxConcurrentMessages));
        logger.info("Initialized backpressure controls for topic: {} with max concurrent: {}",
                   topicName, maxConcurrentMessages);
    }

    /**
     * Attempt to acquire a processing permit for a message
     */
    public boolean tryAcquireProcessingPermit(String topicName, Duration timeout) {
        // Check global system health first
        if (!isSystemHealthy()) {
            logger.warn("System unhealthy, rejecting processing request for topic: {}", topicName);
            return false;
        }

        Semaphore semaphore = processingPermits.get(topicName);
        if (semaphore == null) {
            logger.warn("No backpressure controls found for topic: {}", topicName);
            return true; // Default to allowing if not configured
        }

        try {
            boolean acquired = semaphore.tryAcquire(timeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
            if (acquired) {
                activeProcessingCount.incrementAndGet();
                updateTopicState(topicName, true);
            } else {
                updateTopicState(topicName, false);
                logger.debug("Failed to acquire processing permit for topic: {} within timeout: {}",
                           topicName, timeout);
            }
            return acquired;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warn("Interrupted while waiting for processing permit for topic: {}", topicName);
            return false;
        }
    }

    /**
     * Release a processing permit after message processing
     */
    public void releaseProcessingPermit(String topicName, Duration processingDuration) {
        Semaphore semaphore = processingPermits.get(topicName);
        if (semaphore != null) {
            semaphore.release();
            activeProcessingCount.decrementAndGet();
            totalProcessingTime.addAndGet(processingDuration.toMillis());

            TopicBackpressureState state = topicStates.get(topicName);
            if (state != null) {
                state.recordProcessingComplete(processingDuration);
            }
        }
    }

    /**
     * Check if the system is healthy enough to process new messages
     */
    private boolean isSystemHealthy() {
        // Check memory usage
        Runtime runtime = Runtime.getRuntime();
        long usedMemory = runtime.totalMemory() - runtime.freeMemory();
        long maxMemory = runtime.maxMemory();
        double memoryUsagePercent = (double) usedMemory / maxMemory * 100;

        // Update memory metrics periodically
        long now = System.currentTimeMillis();
        if (now - lastMemoryCheck.get() > 5000) { // Every 5 seconds
            metricsCollector.recordMemoryUsage(usedMemory, maxMemory);
            lastMemoryCheck.set(now);
        }

        if (memoryUsagePercent > properties.getBackpressure().getMaxMemoryUsagePercent()) {
            logger.warn("Memory usage too high: {}%, threshold: {}%",
                       memoryUsagePercent, properties.getBackpressure().getMaxMemoryUsagePercent());
            return false;
        }

        // Check active processing count
        int activeCount = activeProcessingCount.get();
        int maxActive = properties.getBackpressure().getMaxGlobalConcurrentMessages();
        if (activeCount >= maxActive) {
            logger.warn("Too many active processing tasks: {}, max: {}", activeCount, maxActive);
            return false;
        }

        return true;
    }

    /**
     * Update topic-specific backpressure state
     */
    private void updateTopicState(String topicName, boolean permitAcquired) {
        TopicBackpressureState state = topicStates.get(topicName);
        if (state != null) {
            if (permitAcquired) {
                state.recordPermitAcquired();
            } else {
                state.recordPermitRejected();
            }
        }
    }

    /**
     * Get current backpressure statistics for a topic
     */
    public BackpressureStatistics getTopicStatistics(String topicName) {
        TopicBackpressureState state = topicStates.get(topicName);
        Semaphore semaphore = processingPermits.get(topicName);

        if (state == null || semaphore == null) {
            return null;
        }

        return new BackpressureStatistics(
            topicName,
            semaphore.availablePermits(),
            state.getPermitsAcquired(),
            state.getPermitsRejected(),
            state.getAverageProcessingTime(),
            state.getLastActivityTime()
        );
    }

    /**
     * Get global system statistics
     */
    public GlobalBackpressureStatistics getGlobalStatistics() {
        Runtime runtime = Runtime.getRuntime();
        long usedMemory = runtime.totalMemory() - runtime.freeMemory();
        long maxMemory = runtime.maxMemory();

        return new GlobalBackpressureStatistics(
            activeProcessingCount.get(),
            properties.getBackpressure().getMaxGlobalConcurrentMessages(),
            usedMemory,
            maxMemory,
            isSystemHealthy(),
            topicStates.size()
        );
    }

    /**
     * Adjust backpressure limits based on system performance
     */
    public void adjustLimits(String topicName, int newLimit) {
        Semaphore currentSemaphore = processingPermits.get(topicName);
        if (currentSemaphore != null) {
            int currentPermits = currentSemaphore.availablePermits();
            int difference = newLimit - (currentPermits + activeProcessingCount.get());

            if (difference > 0) {
                currentSemaphore.release(difference);
                logger.info("Increased processing permits for topic: {} by {}", topicName, difference);
            } else if (difference < 0) {
                try {
                    currentSemaphore.acquire(-difference);
                    logger.info("Decreased processing permits for topic: {} by {}", topicName, -difference);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    logger.warn("Interrupted while adjusting permits for topic: {}", topicName);
                }
            }
        }
    }

    /**
     * Topic-specific backpressure state
     */
    private static class TopicBackpressureState {
        private final String topicName;
        private final AtomicLong permitsAcquired;
        private final AtomicLong permitsRejected;
        private final AtomicLong totalProcessingTime;
        private final AtomicLong processedMessageCount;
        private volatile Instant lastActivityTime;

        public TopicBackpressureState(String topicName) {
            this.topicName = topicName;
            this.permitsAcquired = new AtomicLong(0);
            this.permitsRejected = new AtomicLong(0);
            this.totalProcessingTime = new AtomicLong(0);
            this.processedMessageCount = new AtomicLong(0);
            this.lastActivityTime = Instant.now();
        }

        public void recordPermitAcquired() {
            permitsAcquired.incrementAndGet();
            lastActivityTime = Instant.now();
        }

        public void recordPermitRejected() {
            permitsRejected.incrementAndGet();
            lastActivityTime = Instant.now();
        }

        public void recordProcessingComplete(Duration processingDuration) {
            totalProcessingTime.addAndGet(processingDuration.toMillis());
            processedMessageCount.incrementAndGet();
            lastActivityTime = Instant.now();
        }

        public long getPermitsAcquired() { return permitsAcquired.get(); }
        public long getPermitsRejected() { return permitsRejected.get(); }
        public double getAverageProcessingTime() {
            long count = processedMessageCount.get();
            return count > 0 ? (double) totalProcessingTime.get() / count : 0.0;
        }
        public Instant getLastActivityTime() { return lastActivityTime; }
    }

    /**
     * Backpressure statistics data classes
     */
    public static class BackpressureStatistics {
        private final String topicName;
        private final int availablePermits;
        private final long permitsAcquired;
        private final long permitsRejected;
        private final double averageProcessingTimeMs;
        private final Instant lastActivityTime;

        public BackpressureStatistics(String topicName, int availablePermits, long permitsAcquired,
                                    long permitsRejected, double averageProcessingTimeMs,
                                    Instant lastActivityTime) {
            this.topicName = topicName;
            this.availablePermits = availablePermits;
            this.permitsAcquired = permitsAcquired;
            this.permitsRejected = permitsRejected;
            this.averageProcessingTimeMs = averageProcessingTimeMs;
            this.lastActivityTime = lastActivityTime;
        }

        // Getters
        public String getTopicName() { return topicName; }
        public int getAvailablePermits() { return availablePermits; }
        public long getPermitsAcquired() { return permitsAcquired; }
        public long getPermitsRejected() { return permitsRejected; }
        public double getAverageProcessingTimeMs() { return averageProcessingTimeMs; }
        public Instant getLastActivityTime() { return lastActivityTime; }
        public double getRejectionRate() {
            long total = permitsAcquired + permitsRejected;
            return total > 0 ? (double) permitsRejected / total : 0.0;
        }
    }

    public static class GlobalBackpressureStatistics {
        private final int activeProcessingCount;
        private final int maxGlobalConcurrentMessages;
        private final long usedMemoryBytes;
        private final long maxMemoryBytes;
        private final boolean systemHealthy;
        private final int managedTopicsCount;

        public GlobalBackpressureStatistics(int activeProcessingCount, int maxGlobalConcurrentMessages,
                                          long usedMemoryBytes, long maxMemoryBytes,
                                          boolean systemHealthy, int managedTopicsCount) {
            this.activeProcessingCount = activeProcessingCount;
            this.maxGlobalConcurrentMessages = maxGlobalConcurrentMessages;
            this.usedMemoryBytes = usedMemoryBytes;
            this.maxMemoryBytes = maxMemoryBytes;
            this.systemHealthy = systemHealthy;
            this.managedTopicsCount = managedTopicsCount;
        }

        // Getters
        public int getActiveProcessingCount() { return activeProcessingCount; }
        public int getMaxGlobalConcurrentMessages() { return maxGlobalConcurrentMessages; }
        public long getUsedMemoryBytes() { return usedMemoryBytes; }
        public long getMaxMemoryBytes() { return maxMemoryBytes; }
        public boolean isSystemHealthy() { return systemHealthy; }
        public int getManagedTopicsCount() { return managedTopicsCount; }
        public double getMemoryUsagePercent() {
            return maxMemoryBytes > 0 ? (double) usedMemoryBytes / maxMemoryBytes * 100 : 0.0;
        }
        public double getProcessingCapacityUsed() {
            return maxGlobalConcurrentMessages > 0 ?
                (double) activeProcessingCount / maxGlobalConcurrentMessages * 100 : 0.0;
        }
    }
}
