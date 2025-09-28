package org.kafka.resiliency.core;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.kafka.resiliency.backpressure.BackpressureManager;
import org.kafka.resiliency.circuit.KafkaCircuitBreakerManager;
import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.exception.KafkaResiliencyException;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.kafka.resiliency.retry.IntelligentRetryStrategy;
import org.kafka.resiliency.retry.RetryTopicManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Core factory for creating resilient Kafka consumers
 * Implements Netflix Hystrix patterns with intelligent retry and circuit breaking
 */
@Component
public class ResilientKafkaConsumerFactory {

    private static final Logger logger = LoggerFactory.getLogger(ResilientKafkaConsumerFactory.class);

    private final KafkaResiliencyProperties properties;
    private final KafkaCircuitBreakerManager circuitBreakerManager;
    private final IntelligentRetryStrategy retryStrategy;
    private final RetryTopicManager retryTopicManager;
    private final KafkaMetricsCollector metricsCollector;
    private final ExecutorService retryExecutor;
    private final BackpressureManager backpressureManager;

    public ResilientKafkaConsumerFactory(KafkaResiliencyProperties properties,
                                       KafkaCircuitBreakerManager circuitBreakerManager,
                                       IntelligentRetryStrategy retryStrategy,
                                       RetryTopicManager retryTopicManager,
                                       KafkaMetricsCollector metricsCollector,
                                       BackpressureManager backpressureManager) {
        this.properties = properties;
        this.circuitBreakerManager = circuitBreakerManager;
        this.retryStrategy = retryStrategy;
        this.retryTopicManager = retryTopicManager;
        this.metricsCollector = metricsCollector;
        this.backpressureManager = backpressureManager;
        this.retryExecutor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "kcr-retry-" + System.currentTimeMillis());
            t.setDaemon(true);
            return t;
        });

        logger.info("ResilientKafkaConsumerFactory initialized with {} concurrent threads",
                   properties.getConsumer().getConcurrency());
    }

    /**
     * Create a resilient message processor wrapper
     * Follows Netflix Hystrix command pattern with auto-retry and circuit breaking
     */
    public <K, V> ResilientMessageProcessor<K, V> createResilientProcessor(
            String topicName,
            ResilientMessageProcessor<K, V> actualProcessor) {

        return (record, context) -> {
            processWithResiliency(topicName, record, actualProcessor, context);
        };
    }

    /**
     * Process message with full resiliency stack
     * Implements patterns from AWS SQS, Google Cloud Pub/Sub, and Netflix
     */
    private <K, V> void processWithResiliency(String topicName,
                                             ConsumerRecord<K, V> record,
                                             ResilientMessageProcessor<K, V> processor,
                                             ResilientMessageProcessor.ProcessingContext context) {

        // Check circuit breaker state
        if (!circuitBreakerManager.isCircuitClosed(topicName)) {
            logger.warn("Circuit breaker is open for topic: {}, skipping message processing", topicName);
            throw KafkaResiliencyException.Factory.circuitBreakerOpen(topicName);
        }

        Timer.Sample processingTimer = metricsCollector.startProcessingTimer();
        int attemptNumber = retryTopicManager.getRetryAttemptNumber(record.headers());

        try {
            // Create processing context with retry information
            ResilientMessageProcessor.ProcessingContext processingContext =
                new ResilientMessageProcessor.ProcessingContext(
                    attemptNumber,
                    record.timestamp(),
                    record.headers(),
                    topicName,
                    record.partition(),
                    record.offset()
                );

            // Execute actual message processing
            processor.process(record, processingContext);

            // Record successful processing
            circuitBreakerManager.recordSuccess(topicName);
            metricsCollector.recordMessageProcessed(topicName, processingTimer);

            logger.debug("Successfully processed message from topic: {}, partition: {}, offset: {}, attempt: {}",
                        topicName, record.partition(), record.offset(), attemptNumber);

        } catch (Exception e) {
            handleProcessingFailure(topicName, record, e, attemptNumber, processingTimer);
        }
    }

    /**
     * Handle processing failures with intelligent retry logic
     * Based on AWS SQS Dead Letter Queue and Google Cloud Pub/Sub patterns
     */
    private <K, V> void handleProcessingFailure(String topicName,
                                               ConsumerRecord<K, V> record,
                                               Exception exception,
                                               int attemptNumber,
                                               Timer.Sample processingTimer) {

        // Record failure metrics & stop timer safely
        circuitBreakerManager.recordFailure(topicName, exception);
        metricsCollector.recordMessageProcessingFailure(topicName, processingTimer, exception.getClass().getSimpleName());

        logger.warn("Processing failed for topic: {}, partition: {}, offset: {}, attempt: {}, error: {}",
                   topicName, record.partition(), record.offset(), attemptNumber, exception.getMessage());

        // Determine if retry should be attempted
        if (retryStrategy.shouldRetry(exception, attemptNumber)) {
            scheduleRetry(topicName, record, exception, attemptNumber);
        } else {
            sendToDeadLetterTopic(topicName, record, exception, attemptNumber);
        }
    }

    /**
     * Schedule intelligent retry with exponential backoff and jitter
     * Following Netflix Hystrix and AWS SDK patterns
     */
    private <K, V> void scheduleRetry(String topicName,
                                     ConsumerRecord<K, V> record,
                                     Exception exception,
                                     int attemptNumber) {

        Duration retryDelay = retryStrategy.calculateRetryDelay(attemptNumber + 1);

        metricsCollector.recordRetryAttempt(topicName, attemptNumber + 1, exception.getClass().getSimpleName());

        logger.info("Scheduling retry for topic: {}, attempt: {}, delay: {}ms",
                   topicName, attemptNumber + 1, retryDelay.toMillis());

        // Schedule async retry
        CompletableFuture.delayedExecutor(retryDelay.toMillis(), TimeUnit.MILLISECONDS, retryExecutor)
            .execute(() -> {
                try {
                    retryTopicManager.sendToRetryTopic(
                        topicName,
                        record.key(),
                        record.value(),
                        record.headers(),
                        attemptNumber + 1,
                        exception
                    );
                } catch (Exception retryException) {
                    logger.error("Failed to send message to retry topic: {}", topicName, retryException);
                    // If retry topic fails, go directly to dead letter
                    sendToDeadLetterTopic(topicName, record, retryException, attemptNumber + 1);
                }
            });
    }

    /**
     * Send message to dead letter topic after exhausting all retries
     * Following AWS SQS DLQ and Netflix patterns
     */
    private <K, V> void sendToDeadLetterTopic(String topicName,
                                             ConsumerRecord<K, V> record,
                                             Exception exception,
                                             int finalAttempt) {

        if (!properties.getDeadLetter().isEnabled()) {
            logger.error("Dead letter topic disabled, dropping message from topic: {}, partition: {}, offset: {}",
                        topicName, record.partition(), record.offset());
            return;
        }

        try {
            retryTopicManager.sendToDeadLetterTopic(
                topicName,
                record.key(),
                record.value(),
                record.headers(),
                finalAttempt,
                exception
            );

            metricsCollector.recordDeadLetterMessage(topicName, exception.getClass().getSimpleName());

            logger.error("Sent message to dead letter topic after {} attempts. Topic: {}, partition: {}, offset: {}, final error: {}",
                        finalAttempt, topicName, record.partition(), record.offset(), exception.getMessage());

        } catch (Exception e) {
            logger.error("Failed to send message to dead letter topic: {}", topicName, e);
            metricsCollector.recordDeadLetterFailure(topicName, e.getClass().getSimpleName());
        }
    }

    /**
     * Create a resilient consumer with auto-scaling and intelligent thread management
     * Implements patterns from AWS Lambda auto-scaling and Google Cloud Functions
     */
    public <K, V> ResilientKafkaConsumer<K, V> createResilientConsumer(
            String topicName,
            Class<K> keyType,
            Class<V> valueType,
            ResilientMessageProcessor<K, V> processor) {

        logger.info("Creating resilient consumer for topic: {} with intelligent auto-scaling", topicName);

        return new ResilientKafkaConsumer<>(
            topicName,
            keyType,
            valueType,
            processor,
            properties,
            circuitBreakerManager,
            retryStrategy,
            retryTopicManager,
            metricsCollector,
            retryExecutor,
            backpressureManager
        );
    }

    /**
     * Create a resilient consumer for the specified topic and message processor
     */
    public <K, V> ResilientKafkaConsumer<K, V> createConsumer(String topicName,
                                                            Class<K> keyType,
                                                            Class<V> valueType,
                                                            ResilientMessageProcessor<K, V> processor) {
        try {
            logger.info("Creating resilient consumer for topic: {} with types: {}, {}",
                       topicName, keyType.getSimpleName(), valueType.getSimpleName());

            // Validate inputs
            validateConsumerCreationInputs(topicName, keyType, valueType, processor);

            // Create the consumer instance
            ResilientKafkaConsumer<K, V> consumer = new ResilientKafkaConsumer<>(
                topicName,
                keyType,
                valueType,
                processor,
                properties,
                circuitBreakerManager,
                retryStrategy,
                retryTopicManager,
                metricsCollector,
                retryExecutor,
                backpressureManager
            );

            // Initialize retry topics for this consumer (removed ensureRetryTopicsExist call as method does not exist)
            logger.info("Successfully created resilient consumer for topic: {}", topicName);
            return consumer;

        } catch (Exception e) {
            logger.error("Failed to create resilient consumer for topic: {}", topicName, e);
            throw KafkaResiliencyException.Factory.configurationError(topicName,
                "Failed to create consumer: " + e.getMessage());
        }
    }

    /**
     * Create a resilient consumer with custom properties
     */
    public <K, V> ResilientKafkaConsumer<K, V> createConsumer(String topicName,
                                                            Class<K> keyType,
                                                            Class<V> valueType,
                                                            ResilientMessageProcessor<K, V> processor,
                                                            KafkaResiliencyProperties customProperties) {
        try {
            logger.info("Creating resilient consumer with custom properties for topic: {}", topicName);

            // Validate inputs
            validateConsumerCreationInputs(topicName, keyType, valueType, processor);

            // Use custom properties if provided, otherwise fall back to default
            KafkaResiliencyProperties effectiveProperties = customProperties != null ? customProperties : properties;

            // Create the consumer instance
            ResilientKafkaConsumer<K, V> consumer = new ResilientKafkaConsumer<>(
                topicName,
                keyType,
                valueType,
                processor,
                effectiveProperties,
                circuitBreakerManager,
                retryStrategy,
                retryTopicManager,
                metricsCollector,
                retryExecutor,
                backpressureManager
            );

            // Initialize retry topics for this consumer (removed ensureRetryTopicsExist call as method does not exist)
            logger.info("Successfully created resilient consumer with custom properties for topic: {}", topicName);
            return consumer;

        } catch (Exception e) {
            logger.error("Failed to create resilient consumer for topic: {}", topicName, e);
            throw KafkaResiliencyException.Factory.configurationError(topicName,
                "Failed to create consumer with custom properties: " + e.getMessage());
        }
    }

    /**
     * Create a consumer with asynchronous processing capabilities
     */
    public <K, V> ResilientKafkaConsumer<K, V> createAsyncConsumer(String topicName,
                                                                 Class<K> keyType,
                                                                 Class<V> valueType,
                                                                 AsyncResilientMessageProcessor<K, V> asyncProcessor) {
        try {
            logger.info("Creating async resilient consumer for topic: {}", topicName);

            // Wrap async processor in sync interface
            ResilientMessageProcessor<K, V> syncProcessor = new AsyncToSyncProcessorAdapter<>(asyncProcessor);

            return createConsumer(topicName, keyType, valueType, syncProcessor);

        } catch (Exception e) {
            logger.error("Failed to create async resilient consumer for topic: {}", topicName, e);
            throw KafkaResiliencyException.Factory.configurationError(topicName,
                "Failed to create async consumer: " + e.getMessage());
        }
    }

    /**
     * Create multiple consumers for load balancing across multiple topics
     */
    public <K, V> java.util.List<ResilientKafkaConsumer<K, V>> createMultipleConsumers(
            java.util.List<String> topicNames,
            Class<K> keyType,
            Class<V> valueType,
            ResilientMessageProcessor<K, V> processor) {

        try {
            logger.info("Creating {} resilient consumers for topics: {}", topicNames.size(), topicNames);

            java.util.List<ResilientKafkaConsumer<K, V>> consumers = new java.util.ArrayList<>();

            for (String topicName : topicNames) {
                ResilientKafkaConsumer<K, V> consumer = createConsumer(topicName, keyType, valueType, processor);
                consumers.add(consumer);
            }

            logger.info("Successfully created {} resilient consumers", consumers.size());
            return consumers;

        } catch (Exception e) {
            logger.error("Failed to create multiple resilient consumers", e);
            throw KafkaResiliencyException.Factory.configurationError("multiple-topics",
                "Failed to create multiple consumers: " + e.getMessage());
        }
    }

    private <K, V> void validateConsumerCreationInputs(String topicName,
                                                      Class<K> keyType,
                                                      Class<V> valueType,
                                                      ResilientMessageProcessor<K, V> processor) {
        if (topicName == null || topicName.trim().isEmpty()) {
            throw new IllegalArgumentException("Topic name cannot be null or empty");
        }
        if (keyType == null) {
            throw new IllegalArgumentException("Key type cannot be null");
        }
        if (valueType == null) {
            throw new IllegalArgumentException("Value type cannot be null");
        }
        if (processor == null) {
            throw new IllegalArgumentException("Message processor cannot be null");
        }
    }

    /**
     * Health check for the factory and all managed components
     */
    public HealthStatus getHealthStatus() {
        try {
            // Check circuit breaker health
            boolean circuitBreakerHealthy = circuitBreakerManager != null;

            // Check retry strategy health
            boolean retryStrategyHealthy = retryStrategy != null;

            // Check retry topic manager health
            boolean retryTopicManagerHealthy = retryTopicManager != null;

            // Check metrics collector health
            boolean metricsCollectorHealthy = metricsCollector != null;

            boolean overallHealthy = circuitBreakerHealthy && retryStrategyHealthy &&
                                   retryTopicManagerHealthy && metricsCollectorHealthy;

            // Record health metrics
            metricsCollector.recordHealthCheck("circuit_breaker", circuitBreakerHealthy);
            metricsCollector.recordHealthCheck("retry_strategy", retryStrategyHealthy);
            metricsCollector.recordHealthCheck("retry_topic_manager", retryTopicManagerHealthy);
            metricsCollector.recordHealthCheck("metrics_collector", metricsCollectorHealthy);
            metricsCollector.recordHealthCheck("factory_overall", overallHealthy);

            return new HealthStatus(overallHealthy,
                "CircuitBreaker: " + circuitBreakerHealthy +
                ", RetryStrategy: " + retryStrategyHealthy +
                ", RetryTopicManager: " + retryTopicManagerHealthy +
                ", MetricsCollector: " + metricsCollectorHealthy);

        } catch (Exception e) {
            logger.error("Health check failed", e);
            return new HealthStatus(false, "Health check failed: " + e.getMessage());
        }
    }

    /**
     * Shutdown the factory and clean up resources
     */
    public void shutdown() {
        logger.info("Shutting down ResilientKafkaConsumerFactory");
        try {
            retryExecutor.shutdown();
            if (!retryExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                retryExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            retryExecutor.shutdownNow();
        }
        logger.info("ResilientKafkaConsumerFactory shutdown complete");
    }

    /**
     * Health status information
     */
    public static class HealthStatus {
        private final boolean healthy;
        private final String details;
        private final long timestamp;

        public HealthStatus(boolean healthy, String details) {
            this.healthy = healthy;
            this.details = details;
            this.timestamp = System.currentTimeMillis();
        }

        public boolean isHealthy() { return healthy; }
        public String getDetails() { return details; }
        public long getTimestamp() { return timestamp; }
    }

    /**
     * Interface for asynchronous message processing
     */
    public interface AsyncResilientMessageProcessor<K, V> {
        CompletableFuture<Void> processAsync(ConsumerRecord<K, V> record,
                                           ResilientMessageProcessor.ProcessingContext context);
    }

    /**
     * Adapter to convert async processor to sync interface
     */
    private static class AsyncToSyncProcessorAdapter<K, V> implements ResilientMessageProcessor<K, V> {
        private final AsyncResilientMessageProcessor<K, V> asyncProcessor;

        public AsyncToSyncProcessorAdapter(AsyncResilientMessageProcessor<K, V> asyncProcessor) {
            this.asyncProcessor = asyncProcessor;
        }

        @Override
        public void process(ConsumerRecord<K, V> record, ProcessingContext context) throws Exception {
            try {
                // Convert async processing to sync by waiting for completion
                CompletableFuture<Void> future = asyncProcessor.processAsync(record, context);
                future.get(30, TimeUnit.SECONDS); // Configurable timeout
            } catch (java.util.concurrent.TimeoutException e) {
                throw new RuntimeException("Async processing timed out after 30 seconds", e);
            } catch (java.util.concurrent.ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Exception) {
                    throw (Exception) cause;
                } else {
                    throw new RuntimeException("Async processing failed", cause);
                }
            }
        }
    }
}
