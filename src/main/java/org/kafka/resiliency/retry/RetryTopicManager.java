package org.kafka.resiliency.retry;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages retry topics and dead letter topics with automatic creation
 * Implements patterns from AWS SQS DLQ and Google Cloud Pub/Sub retry topics
 */
public class RetryTopicManager {

    private static final Logger logger = LoggerFactory.getLogger(RetryTopicManager.class);

    // Header keys for retry metadata
    private static final String RETRY_ATTEMPT_HEADER = "kcr.retry.attempt";
    private static final String ORIGINAL_TOPIC_HEADER = "kcr.original.topic";
    private static final String FAILURE_REASON_HEADER = "kcr.failure.reason";
    private static final String FAILURE_TIMESTAMP_HEADER = "kcr.failure.timestamp";
    private static final String ORIGINAL_TIMESTAMP_HEADER = "kcr.original.timestamp";

    private final KafkaResiliencyProperties properties;
    private final KafkaMetricsCollector metricsCollector;
    private final ConcurrentHashMap<String, Boolean> createdTopics;

    private final KafkaProducer<Object, Object> retryProducer;
    private final AdminClient adminClient;

    public RetryTopicManager(KafkaResiliencyProperties properties,
                           KafkaMetricsCollector metricsCollector,
                           AdminClient adminClient,
                           KafkaProducer<Object, Object> retryProducer) {
        this.properties = properties;
        this.metricsCollector = metricsCollector;
        this.adminClient = adminClient;
        this.retryProducer = retryProducer;
        this.createdTopics = new ConcurrentHashMap<>();
    }

    @PostConstruct
    public void initialize() {
        logger.info("Retry Topic Manager initialized with auto-creation enabled: {}",
                   properties.getDeadLetter().isAutoCreateTopics());
    }

    @PreDestroy
    public void cleanup() {
        // Note: Don't close these here as they're managed by Spring
        // if (retryProducer != null) {
        //     retryProducer.close();
        // }
        // if (adminClient != null) {
        //     adminClient.close();
        // }
        logger.info("Retry Topic Manager cleanup completed");
    }

    /**
     * Send message to retry topic with intelligent retry metadata
     */
    public <K, V> CompletableFuture<RecordMetadata> sendToRetryTopic(String originalTopic,
                                                                   K key,
                                                                   V value,
                                                                   Headers originalHeaders,
                                                                   int attemptNumber,
                                                                   Exception failureReason) {

        String retryTopicName = getRetryTopicName(originalTopic);

        // Ensure retry topic exists
        ensureTopicExists(retryTopicName, false);

        // Create enriched headers with retry metadata
        Headers enrichedHeaders = createRetryHeaders(originalHeaders, originalTopic,
                                                    attemptNumber, failureReason);

        ProducerRecord<Object, Object> retryRecord = new ProducerRecord<>(
            retryTopicName,
            null, // partition will be determined by producer
            System.currentTimeMillis(),
            key,
            value,
            enrichedHeaders
        );

        logger.info("Sending message to retry topic: {} (attempt: {}, reason: {})",
                   retryTopicName, attemptNumber, failureReason.getClass().getSimpleName());

        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();

        retryProducer.send(retryRecord, (metadata, exception) -> {
            if (exception != null) {
                logger.error("Failed to send message to retry topic: {}", retryTopicName, exception);
                metricsCollector.recordProcessingError(originalTopic, exception.getClass().getSimpleName());
                future.completeExceptionally(exception);
            } else {
                logger.debug("Successfully sent message to retry topic: {}, partition: {}, offset: {}",
                           retryTopicName, metadata.partition(), metadata.offset());
                metricsCollector.recordRetryAttempt(originalTopic, attemptNumber, exception != null ? exception.getClass().getSimpleName() : "success");
                future.complete(metadata);
            }
        });

        return future;
    }

    /**
     * Send message to dead letter topic after exhausting all retries
     */
    public <K, V> CompletableFuture<RecordMetadata> sendToDeadLetterTopic(String originalTopic,
                                                                        K key,
                                                                        V value,
                                                                        Headers originalHeaders,
                                                                        int finalAttempt,
                                                                        Exception finalFailureReason) {

        String deadLetterTopicName = getDeadLetterTopicName(originalTopic);

        // Ensure dead letter topic exists
        ensureTopicExists(deadLetterTopicName, true);

        // Create enriched headers with failure metadata
        Headers enrichedHeaders = createDeadLetterHeaders(originalHeaders, originalTopic,
                                                         finalAttempt, finalFailureReason);

        ProducerRecord<Object, Object> deadLetterRecord = new ProducerRecord<>(
            deadLetterTopicName,
            null, // partition will be determined by producer
            System.currentTimeMillis(),
            key,
            value,
            enrichedHeaders
        );

        logger.warn("Sending message to dead letter topic: {} after {} attempts (final reason: {})",
                   deadLetterTopicName, finalAttempt, finalFailureReason.getClass().getSimpleName());

        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();

        retryProducer.send(deadLetterRecord, (metadata, exception) -> {
            if (exception != null) {
                logger.error("Failed to send message to dead letter topic: {}", deadLetterTopicName, exception);
                metricsCollector.recordDeadLetterFailure(originalTopic, exception.getClass().getSimpleName());
                future.completeExceptionally(exception);
            } else {
                logger.info("Successfully sent message to dead letter topic: {}, partition: {}, offset: {}",
                           deadLetterTopicName, metadata.partition(), metadata.offset());
                metricsCollector.recordDeadLetterSuccess(originalTopic);
                future.complete(metadata);
            }
        });

        return future;
    }

    /**
     * Extract retry attempt number from message headers
     */
    public int getRetryAttemptNumber(Headers headers) {
        Header retryHeader = headers.lastHeader(RETRY_ATTEMPT_HEADER);
        if (retryHeader != null && retryHeader.value() != null) {
            try {
                return Integer.parseInt(new String(retryHeader.value(), StandardCharsets.UTF_8));
            } catch (NumberFormatException e) {
                logger.warn("Invalid retry attempt header value, defaulting to 0");
            }
        }
        return 0; // First attempt
    }

    /**
     * Get original topic name from headers
     */
    public String getOriginalTopic(Headers headers) {
        Header originalTopicHeader = headers.lastHeader(ORIGINAL_TOPIC_HEADER);
        if (originalTopicHeader != null && originalTopicHeader.value() != null) {
            return new String(originalTopicHeader.value(), StandardCharsets.UTF_8);
        }
        return null;
    }


    private String getRetryTopicName(String originalTopic) {
        return originalTopic + properties.getDeadLetter().getTopicSuffix() + "-retry";
    }

    private String getDeadLetterTopicName(String originalTopic) {
        return properties.getDeadLetter().getTopicPrefix() + originalTopic + properties.getDeadLetter().getTopicSuffix();
    }

    private void ensureTopicExists(String topicName, boolean isDeadLetter) {
        if (!properties.getDeadLetter().isAutoCreateTopics()) {
            return; // Topic auto-creation disabled
        }

        if (createdTopics.containsKey(topicName)) {
            return; // Topic already created
        }

        try {
            // Create topic with appropriate configuration
            NewTopic newTopic = new NewTopic(topicName, 3, (short) 2); // 3 partitions, replication factor 2

            if (isDeadLetter) {
                // Dead letter topics should have longer retention
                newTopic.configs(Map.of(
                    "retention.ms", String.valueOf(7 * 24 * 60 * 60 * 1000L), // 7 days
                    "cleanup.policy", "delete"
                ));
            } else {
                // Retry topics should have shorter retention
                newTopic.configs(Map.of(
                    "retention.ms", String.valueOf(24 * 60 * 60 * 1000L), // 1 day
                    "cleanup.policy", "delete"
                ));
            }

            CreateTopicsResult result = adminClient.createTopics(Collections.singleton(newTopic));
            result.all().get(); // Wait for completion

            createdTopics.put(topicName, true);
            logger.info("Successfully created topic: {}", topicName);

        } catch (Exception e) {
            if (e.getMessage() != null && e.getMessage().contains("TopicExistsException")) {
                createdTopics.put(topicName, true);
                logger.debug("Topic already exists: {}", topicName);
            } else {
                logger.error("Failed to create topic: {}", topicName, e);
            }
        }
    }

    private Headers createRetryHeaders(Headers originalHeaders, String originalTopic,
                                     int attemptNumber, Exception failureReason) {
        Headers enrichedHeaders = new RecordHeaders(originalHeaders);

        // Add retry metadata
        enrichedHeaders.add(RETRY_ATTEMPT_HEADER,
                          String.valueOf(attemptNumber).getBytes(StandardCharsets.UTF_8));
        enrichedHeaders.add(ORIGINAL_TOPIC_HEADER,
                          originalTopic.getBytes(StandardCharsets.UTF_8));
        enrichedHeaders.add(FAILURE_REASON_HEADER,
                          failureReason.getClass().getSimpleName().getBytes(StandardCharsets.UTF_8));
        enrichedHeaders.add(FAILURE_TIMESTAMP_HEADER,
                          String.valueOf(Instant.now().toEpochMilli()).getBytes(StandardCharsets.UTF_8));

        // Add original timestamp if not already present
        if (originalHeaders.lastHeader(ORIGINAL_TIMESTAMP_HEADER) == null) {
            enrichedHeaders.add(ORIGINAL_TIMESTAMP_HEADER,
                              String.valueOf(System.currentTimeMillis()).getBytes(StandardCharsets.UTF_8));
        }

        return enrichedHeaders;
    }

    private Headers createDeadLetterHeaders(Headers originalHeaders, String originalTopic,
                                          int finalAttempt, Exception finalFailureReason) {
        Headers enrichedHeaders = new RecordHeaders(originalHeaders);

        // Add dead letter metadata
        enrichedHeaders.add(RETRY_ATTEMPT_HEADER,
                          String.valueOf(finalAttempt).getBytes(StandardCharsets.UTF_8));
        enrichedHeaders.add(ORIGINAL_TOPIC_HEADER,
                          originalTopic.getBytes(StandardCharsets.UTF_8));
        enrichedHeaders.add(FAILURE_REASON_HEADER,
                          finalFailureReason.getClass().getSimpleName().getBytes(StandardCharsets.UTF_8));
        enrichedHeaders.add(FAILURE_TIMESTAMP_HEADER,
                          String.valueOf(Instant.now().toEpochMilli()).getBytes(StandardCharsets.UTF_8));

        // Add stack trace for debugging (truncated to avoid huge headers)
        String stackTrace = getStackTraceAsString(finalFailureReason);
        String truncatedStackTrace = stackTrace.length() > 1000 ?
            stackTrace.substring(0, 1000) + "..." : stackTrace;
        enrichedHeaders.add("kcr.failure.stacktrace",
                          truncatedStackTrace.getBytes(StandardCharsets.UTF_8));

        // Add original timestamp if not already present
        if (originalHeaders.lastHeader(ORIGINAL_TIMESTAMP_HEADER) == null) {
            enrichedHeaders.add(ORIGINAL_TIMESTAMP_HEADER,
                              String.valueOf(System.currentTimeMillis()).getBytes(StandardCharsets.UTF_8));
        }

        return enrichedHeaders;
    }

    /**
     * Get full failure history from headers for debugging
     */
    public FailureMetadata getFailureMetadata(Headers headers) {
        String originalTopic = getHeaderValue(headers, ORIGINAL_TOPIC_HEADER);
        int attemptNumber = getRetryAttemptNumber(headers);
        String failureReason = getHeaderValue(headers, FAILURE_REASON_HEADER);
        String failureTimestamp = getHeaderValue(headers, FAILURE_TIMESTAMP_HEADER);
        String originalTimestamp = getHeaderValue(headers, ORIGINAL_TIMESTAMP_HEADER);
        String stackTrace = getHeaderValue(headers, "kcr.failure.stacktrace");

        return new FailureMetadata(originalTopic, attemptNumber, failureReason,
                                 failureTimestamp, originalTimestamp, stackTrace);
    }

    /**
     * Check if message is from retry topic
     */
    public boolean isRetryMessage(Headers headers) {
        return headers.lastHeader(RETRY_ATTEMPT_HEADER) != null;
    }

    /**
     * Get list of all retry topics for monitoring
     */
    public Set<String> getCreatedRetryTopics() {
        return createdTopics.keySet();
    }

    private String getHeaderValue(Headers headers, String key) {
        Header header = headers.lastHeader(key);
        return header != null && header.value() != null ?
            new String(header.value(), StandardCharsets.UTF_8) : null;
    }

    private String getStackTraceAsString(Exception e) {
        java.io.StringWriter sw = new java.io.StringWriter();
        java.io.PrintWriter pw = new java.io.PrintWriter(sw);
        e.printStackTrace(pw);
        return sw.toString();
    }

    /**
     * Failure metadata for monitoring and debugging
     */
    public static class FailureMetadata {
        private final String originalTopic;
        private final int attemptNumber;
        private final String failureReason;
        private final String failureTimestamp;
        private final String originalTimestamp;
        private final String stackTrace;

        public FailureMetadata(String originalTopic, int attemptNumber, String failureReason,
                             String failureTimestamp, String originalTimestamp, String stackTrace) {
            this.originalTopic = originalTopic;
            this.attemptNumber = attemptNumber;
            this.failureReason = failureReason;
            this.failureTimestamp = failureTimestamp;
            this.originalTimestamp = originalTimestamp;
            this.stackTrace = stackTrace;
        }

        // Getters
        public String getOriginalTopic() { return originalTopic; }
        public int getAttemptNumber() { return attemptNumber; }
        public String getFailureReason() { return failureReason; }
        public String getFailureTimestamp() { return failureTimestamp; }
        public String getOriginalTimestamp() { return originalTimestamp; }
        public String getStackTrace() { return stackTrace; }

        @Override
        public String toString() {
            return String.format("FailureMetadata{topic='%s', attempt=%d, reason='%s', timestamp='%s'}",
                               originalTopic, attemptNumber, failureReason, failureTimestamp);
        }
    }
}
