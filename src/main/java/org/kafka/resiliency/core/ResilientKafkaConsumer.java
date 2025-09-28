package org.kafka.resiliency.core;

import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.kafka.resiliency.autoscale.IntelligentAutoScaler;
import org.kafka.resiliency.backpressure.BackpressureManager;
import org.kafka.resiliency.circuit.KafkaCircuitBreakerManager;
import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.exception.KafkaResiliencyException;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.kafka.resiliency.retry.IntelligentRetryStrategy;
import org.kafka.resiliency.retry.RetryTopicManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Resilient Kafka Consumer with enterprise-grade fault tolerance
 * Implements patterns from AWS SQS, Google Cloud Pub/Sub, and Netflix Hys
 * trix
 * for production-ready message consumption with auto-recovery and intelligent scaling
 */
public class ResilientKafkaConsumer<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(ResilientKafkaConsumer.class);

    private final String topicName;
    private final Class<K> keyType;
    private final Class<V> valueType;
    private final ResilientMessageProcessor<K, V> processor;
    private final KafkaResiliencyProperties properties;
    private final KafkaCircuitBreakerManager circuitBreakerManager;
    private final IntelligentRetryStrategy retryStrategy;
    private final RetryTopicManager retryTopicManager;
    private final KafkaMetricsCollector metricsCollector;
    private final ExecutorService consumerExecutor;
    private final AtomicBoolean running;
    private final BackpressureManager backpressureManager; // new

    private KafkaConsumer<K, V> kafkaConsumer;
    private IntelligentAutoScaler autoScaler;

    public ResilientKafkaConsumer(String topicName,
                                Class<K> keyType,
                                Class<V> valueType,
                                ResilientMessageProcessor<K, V> processor,
                                KafkaResiliencyProperties properties,
                                KafkaCircuitBreakerManager circuitBreakerManager,
                                IntelligentRetryStrategy retryStrategy,
                                RetryTopicManager retryTopicManager,
                                KafkaMetricsCollector metricsCollector,
                                ExecutorService retryExecutor,
                                BackpressureManager backpressureManager) { // new param

        this.topicName = topicName;
        this.keyType = keyType;
        this.valueType = valueType;
        this.processor = processor;
        this.properties = properties;
        this.circuitBreakerManager = circuitBreakerManager;
        this.retryStrategy = retryStrategy;
        this.retryTopicManager = retryTopicManager;
        this.metricsCollector = metricsCollector;
        this.running = new AtomicBoolean(false);
        this.backpressureManager = backpressureManager;

        // Create dedicated executor for this consumer
        this.consumerExecutor = Executors.newFixedThreadPool(
            properties.getConsumer().getConcurrency(),
            r -> {
                Thread t = new Thread(r, "kcr-consumer-" + topicName + "-" + System.currentTimeMillis());
                t.setDaemon(false); // Keep JVM alive
                return t;
            }
        );

        logger.info("Created resilient consumer for topic: {} with {} threads",
                   topicName, properties.getConsumer().getConcurrency());
    }

    /**
     * Start the resilient consumer with intelligent auto-scaling
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting resilient consumer for topic: {}", topicName);

            try {
                initializeKafkaConsumer();
                startConsumerLoop();

                logger.info("Resilient consumer started successfully for topic: {}", topicName);

            } catch (Exception e) {
                logger.error("Failed to start resilient consumer for topic: {}", topicName, e);
                running.set(false);
                throw KafkaResiliencyException.Factory.configurationError(topicName,
                    "Failed to start consumer: " + e.getMessage());
            }
        } else {
            logger.warn("Consumer for topic {} is already running", topicName);
        }
    }

    /**
     * Stop the resilient consumer gracefully
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping resilient consumer for topic: {}", topicName);

            try {
                // Close Kafka consumer
                if (kafkaConsumer != null) {
                    kafkaConsumer.close(Duration.ofSeconds(30));
                }

                // Shutdown executor
                consumerExecutor.shutdown();
                if (!consumerExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                    consumerExecutor.shutdownNow();
                }

                logger.info("Resilient consumer stopped successfully for topic: {}", topicName);

            } catch (Exception e) {
                logger.error("Error stopping consumer for topic: {}", topicName, e);
            }
        }
    }

    /**
     * Check if consumer is running
     */
    public boolean isRunning() {
        return running.get();
    }

    private void initializeKafkaConsumer() {
        Properties consumerProps = createConsumerProperties();

        // Create Kafka consumer with proper serializers
        this.kafkaConsumer = new KafkaConsumer<>(consumerProps);

        // Subscribe to topic and retry topic
        kafkaConsumer.subscribe(Collections.singletonList(topicName));

        logger.debug("Kafka consumer initialized for topic: {}", topicName);
    }

    private Properties createConsumerProperties() {
        Properties props = new Properties();

        // Basic Kafka properties
        props.put("bootstrap.servers", properties.getConsumer().getBootstrapServers());
        props.put("group.id", properties.getConsumer().getGroupId());
        props.put("auto.offset.reset", properties.getConsumer().getAutoOffsetReset());
        props.put("enable.auto.commit", properties.getConsumer().isEnableAutoCommit());
        props.put("max.poll.records", properties.getConsumer().getMaxPollRecords());

        // Timeout configurations for production resilience (aligned with Timeout properties: processing, connection, metadata)
        props.put("session.timeout.ms", (int) properties.getConsumer().getSessionTimeout().toMillis());
        props.put("heartbeat.interval.ms", (int) properties.getConsumer().getHeartbeatInterval().toMillis());
        props.put("max.poll.interval.ms", (int) properties.getConsumer().getMaxPollInterval().toMillis());
        // Corrected: use getConnection() rather than non-existent getConnectionTimeout()
        props.put("connections.max.idle.ms", (int) properties.getTimeout().getConnection().toMillis());
        // Corrected: use processing timeout for request/default API timeouts (previous getters did not exist)
        int processingMs = (int) properties.getTimeout().getProcessing().toMillis();
        props.put("request.timeout.ms", processingMs);
        props.put("default.api.timeout.ms", processingMs);
        // Corrected: use getMetadata() rather than non-existent getMetadataTimeout()
        props.put("metadata.max.age.ms", (int) properties.getTimeout().getMetadata().toMillis());

        // Serializers (using byte arrays for flexibility)
        props.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");

        // Performance optimizations
        props.put("fetch.min.bytes", 1024);
        props.put("fetch.max.wait.ms", 500);
        props.put("max.partition.fetch.bytes", 1048576);

        return props;
    }

    private void startConsumerLoop() {
        consumerExecutor.submit(() -> {
            Thread.currentThread().setName("kcr-main-consumer-" + topicName);

            while (running.get()) {
                try {
                    pollAndProcessMessages();
                } catch (Exception e) {
                    logger.error("Error in consumer loop for topic: {}", topicName, e);

                    // Record error and apply circuit breaker logic
                    circuitBreakerManager.recordFailure(topicName, e);
                    metricsCollector.recordProcessingError(topicName, e.getClass().getSimpleName());

                    // Sleep before retrying to avoid tight error loops
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }

            logger.info("Consumer loop terminated for topic: {}", topicName);
        });
    }

    private void pollAndProcessMessages() {
        if (!circuitBreakerManager.isCircuitClosed(topicName)) {
            logger.debug("Circuit breaker open for topic: {}, skipping poll", topicName);
            try {
                Thread.sleep(properties.getCircuitBreaker().getTimeout().toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return;
        }

        ConsumerRecords<K, V> records = kafkaConsumer.poll(Duration.ofMillis(1000));

        if (records.isEmpty()) {
            return;
        }

        logger.debug("Polled {} records from topic: {}", records.count(), topicName);

        // Process each record with full resiliency
        for (ConsumerRecord<K, V> record : records) {
            processRecord(record);
        }

        // Commit offsets manually for better control
        if (!properties.getConsumer().isEnableAutoCommit()) {
            try {
                kafkaConsumer.commitSync();
            } catch (Exception e) {
                logger.warn("Failed to commit offsets for topic: {}", topicName, e);
                // Don't throw - let retry logic handle it
            }
        }
    }

    private void processRecord(ConsumerRecord<K, V> record) {
        // Backpressure permit acquisition
        long startWait = System.currentTimeMillis();
        if (backpressureManager != null) {
            boolean acquired = backpressureManager.tryAcquireProcessingPermit(
                topicName,
                properties.getBackpressure().getPermitTimeout()
            );
            if (!acquired) {
                metricsCollector.recordBackpressurePermitRejected(topicName, "timeout");
                return; // skip processing this record now
            } else {
                metricsCollector.recordBackpressurePermitAcquired(topicName);
            }
        }
        Timer.Sample sample = metricsCollector.startProcessingTimer();
        long startTime = System.currentTimeMillis();
        try {
            int attemptNumber = retryTopicManager.getRetryAttemptNumber(record.headers());
            ResilientMessageProcessor.ProcessingContext context =
                new ResilientMessageProcessor.ProcessingContext(
                    attemptNumber,
                    record.timestamp(),
                    record.headers(),
                    topicName,
                    record.partition(),
                    record.offset()
                );

            processor.process(record, context);

            long processingTime = System.currentTimeMillis() - startTime;

            // Record success metrics (proper timer usage)
            circuitBreakerManager.recordSuccess(topicName);
            metricsCollector.recordMessageProcessed(topicName, sample);

            if (autoScaler != null) {
                autoScaler.recordProcessingMetrics(
                    topicName,
                    processingTime,
                    getQueueSize(),
                    getCpuUtilization(),
                    getConsumerLag(record.partition())
                );
            }

            logger.debug("Successfully processed message: topic={}, partition={}, offset={}",
                        topicName, record.partition(), record.offset());

        } catch (Exception e) {
            // Record failure with timer (ensures latency captured even on errors)
            metricsCollector.recordMessageProcessingFailure(topicName, sample, e.getClass().getSimpleName());
            handleProcessingError(record, e);
        } finally {
            if (backpressureManager != null) {
                long durationMs = System.currentTimeMillis() - startTime;
                backpressureManager.releaseProcessingPermit(topicName, Duration.ofMillis(durationMs));
            }
        }
    }

    private void handleProcessingError(ConsumerRecord<K, V> record, Exception e) {
        logger.warn("Processing failed for message: topic={}, partition={}, offset={}, error={}",
                   topicName, record.partition(), record.offset(), e.getMessage());

        // Record failure for circuit breaker (metrics already captured in processRecord)
        circuitBreakerManager.recordFailure(topicName, e);

        int attemptNumber = retryTopicManager.getRetryAttemptNumber(record.headers());

        if (retryStrategy.shouldRetry(e, attemptNumber)) {
            scheduleRetry(record, e, attemptNumber);
        } else {
            sendToDeadLetter(record, e, attemptNumber);
        }
    }

    private void scheduleRetry(ConsumerRecord<K, V> record, Exception e, int attemptNumber) {
        try {
            retryTopicManager.sendToRetryTopic(
                topicName,
                record.key(),
                record.value(),
                record.headers(),
                attemptNumber + 1,
                e
            );

            metricsCollector.recordRetryAttempt(topicName, attemptNumber + 1, e.getClass().getSimpleName());

        } catch (Exception retryException) {
            logger.error("Failed to send to retry topic: {}", topicName, retryException);
            sendToDeadLetter(record, retryException, attemptNumber + 1);
        }
    }

    private void sendToDeadLetter(ConsumerRecord<K, V> record, Exception e, int finalAttempt) {
        try {
            retryTopicManager.sendToDeadLetterTopic(
                topicName,
                record.key(),
                record.value(),
                record.headers(),
                finalAttempt,
                e
            );

            metricsCollector.recordDeadLetterMessage(topicName, e.getClass().getSimpleName());

        } catch (Exception dlqException) {
            logger.error("Failed to send to dead letter topic: {}", topicName, dlqException);
            metricsCollector.recordDeadLetterFailure(topicName, dlqException.getClass().getSimpleName());
        }
    }

    // Helper methods for auto-scaling metrics
    private int getQueueSize() {
        try {
            // Get the approximate number of messages waiting to be processed
            // This implementation uses Kafka's consumer lag metrics
            return (int) Math.min(Integer.MAX_VALUE, getTotalConsumerLag());
        } catch (Exception e) {
            logger.warn("Failed to get queue size for topic: {}", topicName, e);
            return 0;
        }
    }

    private double getCpuUtilization() {
        try {
            // Get CPU utilization from JVM management beans
            com.sun.management.OperatingSystemMXBean osBean =
                (com.sun.management.OperatingSystemMXBean)
                java.lang.management.ManagementFactory.getOperatingSystemMXBean();

            double cpuUsage = osBean.getProcessCpuLoad();
            return cpuUsage >= 0 ? cpuUsage : 0.0;
        } catch (Exception e) {
            logger.warn("Failed to get CPU utilization for topic: {}", topicName, e);
            return 0.5; // Default to 50% if unable to measure
        }
    }

    private long getConsumerLag(int partition) {
        try {
            if (kafkaConsumer == null) {
                return 0;
            }

            // Get the high water mark for the partition
            org.apache.kafka.common.TopicPartition topicPartition =
                new org.apache.kafka.common.TopicPartition(topicName, partition);

            java.util.Map<org.apache.kafka.common.TopicPartition, Long> endOffsets =
                kafkaConsumer.endOffsets(java.util.Collections.singletonList(topicPartition));

            // Get current position
            long currentOffset = kafkaConsumer.position(topicPartition);
            long endOffset = endOffsets.getOrDefault(topicPartition, currentOffset);

            return Math.max(0, endOffset - currentOffset);
        } catch (Exception e) {
            logger.warn("Failed to get consumer lag for partition {} of topic: {}", partition, topicName, e);
            return 0;
        }
    }

    private long getTotalConsumerLag() {
        try {
            if (kafkaConsumer == null) {
                return 0;
            }

            long totalLag = 0;
            java.util.Set<org.apache.kafka.common.TopicPartition> assignments = kafkaConsumer.assignment();

            if (assignments.isEmpty()) {
                return 0;
            }

            java.util.Map<org.apache.kafka.common.TopicPartition, Long> endOffsets =
                kafkaConsumer.endOffsets(assignments);

            for (org.apache.kafka.common.TopicPartition partition : assignments) {
                try {
                    long currentOffset = kafkaConsumer.position(partition);
                    long endOffset = endOffsets.getOrDefault(partition, currentOffset);
                    totalLag += Math.max(0, endOffset - currentOffset);
                } catch (Exception e) {
                    logger.debug("Failed to get lag for partition: {}", partition, e);
                }
            }

            return totalLag;
        } catch (Exception e) {
            logger.warn("Failed to get total consumer lag for topic: {}", topicName, e);
            return 0;
        }
    }

    /**
     * Set auto-scaler for dynamic thread management
     */
    public void setAutoScaler(IntelligentAutoScaler autoScaler) {
        this.autoScaler = autoScaler;
        logger.info("Auto-scaler configured for topic: {}", topicName);
    }

    /**
     * Get current processing statistics
     */
    public ProcessingStats getProcessingStats() {
        return new ProcessingStats(
            topicName,
            running.get(),
            getQueueSize(),
            getCpuUtilization(),
            getTotalConsumerLag(),
            properties.getConsumer().getConcurrency()
        );
    }

    /**
     * Processing statistics for monitoring and auto-scaling
     */
    public static class ProcessingStats {
        private final String topicName;
        private final boolean isRunning;
        private final int queueSize;
        private final double cpuUtilization;
        private final long consumerLag;
        private final int currentThreads;

        public ProcessingStats(String topicName, boolean isRunning, int queueSize,
                             double cpuUtilization, long consumerLag, int currentThreads) {
            this.topicName = topicName;
            this.isRunning = isRunning;
            this.queueSize = queueSize;
            this.cpuUtilization = cpuUtilization;
            this.consumerLag = consumerLag;
            this.currentThreads = currentThreads;
        }

        public String getTopicName() { return topicName; }
        public boolean isRunning() { return isRunning; }
        public int getQueueSize() { return queueSize; }
        public double getCpuUtilization() { return cpuUtilization; }
        public long getConsumerLag() { return consumerLag; }
        public int getCurrentThreads() { return currentThreads; }

        @Override
        public String toString() {
            return String.format("ProcessingStats{topic='%s', running=%s, queueSize=%d, cpu=%.2f, lag=%d, threads=%d}",
                               topicName, isRunning, queueSize, cpuUtilization, consumerLag, currentThreads);
        }
    }

    /**
     * Lifecycle method for Spring integration
     */
    @PostConstruct
    public void init() {
        logger.info("Initializing resilient consumer for topic: {}", topicName);
        // Auto-start if configured
        if (properties.getConsumer().isAutoStart()) {
            start();
        }
    }

    /**
     * Lifecycle method for Spring integration
     */
    @PreDestroy
    public void destroy() {
        logger.info("Destroying resilient consumer for topic: {}", topicName);
        stop();
    }
}
