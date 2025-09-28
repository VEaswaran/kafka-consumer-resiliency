package org.kafka.resiliency.autoscale;

import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.Map;
import java.util.List;
import java.util.ArrayList;

/**
 * Intelligent auto-scaler for Kafka consumers
 * Implements patterns similar to AWS Auto Scaling, Google Cloud Auto Scaling,
 * and Kubernetes HPA for dynamic consumer thread management
 */
public class IntelligentAutoScaler {

    private static final Logger logger = LoggerFactory.getLogger(IntelligentAutoScaler.class);

    private final KafkaResiliencyProperties properties;
    private final KafkaMetricsCollector metricsCollector;
    private final ScheduledExecutorService scalingExecutor;
    private final ConcurrentHashMap<String, TopicScalingMetrics> topicMetrics;
    private final ConcurrentHashMap<String, AtomicInteger> currentThreadCounts;
    private final ConcurrentHashMap<String, Instant> lastScalingActions;

    public IntelligentAutoScaler(KafkaResiliencyProperties properties,
                               KafkaMetricsCollector metricsCollector) {
        this.properties = properties;
        this.metricsCollector = metricsCollector;
        this.scalingExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "kcr-autoscaler");
            t.setDaemon(true);
            return t;
        });
        this.topicMetrics = new ConcurrentHashMap<>();
        this.currentThreadCounts = new ConcurrentHashMap<>();
        this.lastScalingActions = new ConcurrentHashMap<>();
    }

    @PostConstruct
    public void init() {
        if (properties.getAutoScaling().isEnabled()) {
            logger.info("Starting intelligent auto-scaler with AWS-style scaling algorithms");
            startScalingLoop();
        } else {
            logger.info("Auto-scaling is disabled");
        }
    }

    @PreDestroy
    public void shutdown() {
        logger.info("Shutting down intelligent auto-scaler");
        scalingExecutor.shutdown();
        try {
            if (!scalingExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                scalingExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            scalingExecutor.shutdownNow();
        }
    }

    /**
     * Record processing metrics for auto-scaling decisions
     */
    public void recordProcessingMetrics(String topicName, long processingTime,
                                      int queueSize, double cpuUtilization, long consumerLag) {
        TopicScalingMetrics metrics = topicMetrics.computeIfAbsent(topicName,
            k -> new TopicScalingMetrics(topicName));

        metrics.recordMetrics(processingTime, queueSize, cpuUtilization, consumerLag);

        logger.debug("Recorded metrics for topic {}: processingTime={}ms, queueSize={}, cpu={}, lag={}",
                    topicName, processingTime, queueSize, cpuUtilization, consumerLag);
    }

    /**
     * Get current thread count for a topic
     */
    public int getCurrentThreadCount(String topicName) {
        return currentThreadCounts.computeIfAbsent(topicName,
            k -> new AtomicInteger(properties.getConsumer().getConcurrency())).get();
    }

    /**
     * Set thread count for a topic
     */
    public void setThreadCount(String topicName, int threadCount) {
        currentThreadCounts.computeIfAbsent(topicName,
            k -> new AtomicInteger(properties.getConsumer().getConcurrency())).set(threadCount);
        logger.info("Thread count updated for topic {}: {}", topicName, threadCount);
    }

    private void startScalingLoop() {
        scalingExecutor.scheduleWithFixedDelay(() -> {
            try {
                evaluateScaling();
            } catch (Exception e) {
                logger.error("Error in auto-scaling evaluation", e);
            }
        }, 30, 30, TimeUnit.SECONDS); // Evaluate every 30 seconds
    }

    private void evaluateScaling() {
        for (Map.Entry<String, TopicScalingMetrics> entry : topicMetrics.entrySet()) {
            String topicName = entry.getKey();
            TopicScalingMetrics metrics = entry.getValue();

            try {
                ScalingDecision decision = makeScalingDecision(topicName, metrics);
                if (decision.isScalingNeeded()) {
                    executeScalingDecision(topicName, decision);
                }
            } catch (Exception e) {
                logger.error("Error evaluating scaling for topic: {}", topicName, e);
            }
        }
    }

    private ScalingDecision makeScalingDecision(String topicName, TopicScalingMetrics metrics) {
        ScalingConfig config = createScalingConfig();
        MetricsSnapshot snapshot = metrics.getSnapshot();
        int currentThreads = getCurrentThreadCount(topicName);

        // Check cooldown period
        Instant lastScaling = lastScalingActions.get(topicName);
        if (lastScaling != null) {
            Duration timeSinceLastScaling = Duration.between(lastScaling, Instant.now());
            if (timeSinceLastScaling.compareTo(config.getCooldownPeriod()) < 0) {
                return new ScalingDecision(false, currentThreads,
                    "Cooldown period not expired: " + timeSinceLastScaling);
            }
        }

        // Scale up conditions
        boolean shouldScaleUp = false;
        String scaleUpReason = null;

        // High CPU utilization
        if (snapshot.getAvgCpuUtilization() > config.getScaleUpThreshold()) {
            shouldScaleUp = true;
            scaleUpReason = String.format("High CPU utilization: %.2f%%", snapshot.getAvgCpuUtilization() * 100);
        }

        // High consumer lag
        else if (snapshot.getAvgConsumerLag() > config.getMaxConsumerLag()) {
            shouldScaleUp = true;
            scaleUpReason = String.format("High consumer lag: %d", snapshot.getAvgConsumerLag());
        }

        // High queue size
        else if (snapshot.getAvgQueueSize() > config.getMaxQueueSize()) {
            shouldScaleUp = true;
            scaleUpReason = String.format("High queue size: %d", snapshot.getAvgQueueSize());
        }

        // Slow processing time
        else if (snapshot.getAvgProcessingTime() > config.getMaxProcessingTime().toMillis()) {
            shouldScaleUp = true;
            scaleUpReason = String.format("Slow processing time: %dms", snapshot.getAvgProcessingTime());
        }

        if (shouldScaleUp && currentThreads < config.getMaxThreads()) {
            int targetThreads = Math.min(currentThreads + config.getScaleUpStep(), config.getMaxThreads());
            return new ScalingDecision(true, targetThreads, "SCALE_UP: " + scaleUpReason);
        }

        // Scale down conditions
        boolean shouldScaleDown = false;
        String scaleDownReason = null;

        // Low CPU utilization
        if (snapshot.getAvgCpuUtilization() < config.getScaleDownThreshold()) {
            shouldScaleDown = true;
            scaleDownReason = String.format("Low CPU utilization: %.2f%%", snapshot.getAvgCpuUtilization() * 100);
        }

        // Low consumer lag and queue size
        else if (snapshot.getAvgConsumerLag() < (config.getMaxConsumerLag() * 0.1) &&
                 snapshot.getAvgQueueSize() < (config.getMaxQueueSize() * 0.1)) {
            shouldScaleDown = true;
            scaleDownReason = "Low lag and queue size";
        }

        if (shouldScaleDown && currentThreads > config.getMinThreads()) {
            int targetThreads = Math.max(currentThreads - config.getScaleDownStep(), config.getMinThreads());
            return new ScalingDecision(true, targetThreads, "SCALE_DOWN: " + scaleDownReason);
        }

        return new ScalingDecision(false, currentThreads, "No scaling needed");
    }

    private void executeScalingDecision(String topicName, ScalingDecision decision) {
        logger.info("Executing scaling decision for topic {}: {}", topicName, decision.getReason());

        int previousThreads = getCurrentThreadCount(topicName);
        setThreadCount(topicName, decision.getTargetThreads());
        lastScalingActions.put(topicName, Instant.now());

        // Record scaling metrics using the correct method signature
        String action = decision.getTargetThreads() > previousThreads ? "scale_up" : "scale_down";
        metricsCollector.recordScalingAction(topicName, action, previousThreads, decision.getTargetThreads());
    }

    private ScalingConfig createScalingConfig() {
        KafkaResiliencyProperties.AutoScaling autoScaling = properties.getAutoScaling();

        return new ScalingConfig(
            autoScaling.getMinThreads(),
            autoScaling.getMaxThreads(),
            autoScaling.getScaleUpThreshold() / 100.0, // Convert percentage to decimal
            autoScaling.getScaleDownThreshold() / 100.0,
            autoScaling.getScaleUpCooldown(),
            1000, // maxConsumerLag
            100,  // maxQueueSize
            Duration.ofSeconds(5), // maxProcessingTime
            2, // scaleUpStep
            1  // scaleDownStep
        );
    }

    /**
     * Scaling configuration parameters
     */
    public static class ScalingConfig {
        private final int minThreads;
        private final int maxThreads;
        private final double scaleUpThreshold;
        private final double scaleDownThreshold;
        private final Duration cooldownPeriod;
        private final long maxConsumerLag;
        private final int maxQueueSize;
        private final Duration maxProcessingTime;
        private final int scaleUpStep;
        private final int scaleDownStep;

        public ScalingConfig(int minThreads, int maxThreads, double scaleUpThreshold,
                           double scaleDownThreshold, Duration cooldownPeriod,
                           long maxConsumerLag, int maxQueueSize, Duration maxProcessingTime,
                           int scaleUpStep, int scaleDownStep) {
            this.minThreads = minThreads;
            this.maxThreads = maxThreads;
            this.scaleUpThreshold = scaleUpThreshold;
            this.scaleDownThreshold = scaleDownThreshold;
            this.cooldownPeriod = cooldownPeriod;
            this.maxConsumerLag = maxConsumerLag;
            this.maxQueueSize = maxQueueSize;
            this.maxProcessingTime = maxProcessingTime;
            this.scaleUpStep = scaleUpStep;
            this.scaleDownStep = scaleDownStep;
        }

        // Getters
        public int getMinThreads() { return minThreads; }
        public int getMaxThreads() { return maxThreads; }
        public double getScaleUpThreshold() { return scaleUpThreshold; }
        public double getScaleDownThreshold() { return scaleDownThreshold; }
        public Duration getCooldownPeriod() { return cooldownPeriod; }
        public long getMaxConsumerLag() { return maxConsumerLag; }
        public int getMaxQueueSize() { return maxQueueSize; }
        public Duration getMaxProcessingTime() { return maxProcessingTime; }
        public int getScaleUpStep() { return scaleUpStep; }
        public int getScaleDownStep() { return scaleDownStep; }
    }

    /**
     * Scaling decision result
     */
    public static class ScalingDecision {
        private final boolean scalingNeeded;
        private final int targetThreads;
        private final String reason;

        public ScalingDecision(boolean scalingNeeded, int targetThreads, String reason) {
            this.scalingNeeded = scalingNeeded;
            this.targetThreads = targetThreads;
            this.reason = reason;
        }

        public boolean isScalingNeeded() { return scalingNeeded; }
        public int getTargetThreads() { return targetThreads; }
        public String getReason() { return reason; }

        @Override
        public String toString() {
            return String.format("ScalingDecision{needed=%s, targetThreads=%d, reason='%s'}",
                               scalingNeeded, targetThreads, reason);
        }
    }

    /**
     * Topic-specific scaling metrics
     */
    private static class TopicScalingMetrics {
        private final List<Long> processingTimes;
        private final List<Integer> queueSizes;
        private final List<Double> cpuUtilizations;
        private final List<Long> consumerLags;
        private final AtomicLong lastUpdate;

        public TopicScalingMetrics(String topicName) {
            // topicName parameter is used for constructor but not stored as field since it's not needed
            this.processingTimes = new ArrayList<>();
            this.queueSizes = new ArrayList<>();
            this.cpuUtilizations = new ArrayList<>();
            this.consumerLags = new ArrayList<>();
            this.lastUpdate = new AtomicLong(System.currentTimeMillis());
        }

        public synchronized void recordMetrics(long processingTime, int queueSize,
                                             double cpuUtilization, long consumerLag) {
            final int maxSamples = 10; // Moved to local variable as suggested by compiler
            addSample(processingTimes, processingTime, maxSamples);
            addSample(queueSizes, queueSize, maxSamples);
            addSample(cpuUtilizations, cpuUtilization, maxSamples);
            addSample(consumerLags, consumerLag, maxSamples);
            lastUpdate.set(System.currentTimeMillis());
        }

        private <T> void addSample(List<T> list, T value, int maxSamples) {
            list.add(value);
            if (list.size() > maxSamples) {
                list.remove(0);
            }
        }

        public synchronized MetricsSnapshot getSnapshot() {
            if (processingTimes.isEmpty()) {
                return new MetricsSnapshot(0, 0, 0.0, 0);
            }

            long avgProcessingTime = processingTimes.stream()
                .mapToLong(Long::longValue).sum() / processingTimes.size();

            int avgQueueSize = queueSizes.stream()
                .mapToInt(Integer::intValue).sum() / queueSizes.size();

            double avgCpuUtilization = cpuUtilizations.stream()
                .mapToDouble(Double::doubleValue).sum() / cpuUtilizations.size();

            long avgConsumerLag = consumerLags.stream()
                .mapToLong(Long::longValue).sum() / consumerLags.size();

            return new MetricsSnapshot(avgProcessingTime, avgQueueSize, avgCpuUtilization, avgConsumerLag);
        }
    }

    /**
     * Snapshot of metrics for scaling decisions
     */
    private static class MetricsSnapshot {
        private final long avgProcessingTime;
        private final int avgQueueSize;
        private final double avgCpuUtilization;
        private final long avgConsumerLag;

        public MetricsSnapshot(long avgProcessingTime, int avgQueueSize,
                             double avgCpuUtilization, long avgConsumerLag) {
            this.avgProcessingTime = avgProcessingTime;
            this.avgQueueSize = avgQueueSize;
            this.avgCpuUtilization = avgCpuUtilization;
            this.avgConsumerLag = avgConsumerLag;
        }

        public long getAvgProcessingTime() { return avgProcessingTime; }
        public int getAvgQueueSize() { return avgQueueSize; }
        public double getAvgCpuUtilization() { return avgCpuUtilization; }
        public long getAvgConsumerLag() { return avgConsumerLag; }
    }
}
