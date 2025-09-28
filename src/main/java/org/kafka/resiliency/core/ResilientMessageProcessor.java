package org.kafka.resiliency.core;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;

/**
 * Interface for processing Kafka messages with resilience support
 * Provides context information for intelligent processing decisions
 */
public interface ResilientMessageProcessor<K, V> {

    /**
     * Process a Kafka message with resilience context
     *
     * @param record The Kafka consumer record to process
     * @param context Processing context with retry and metadata information
     * @throws Exception if processing fails (will be handled by retry logic)
     */
    void process(ConsumerRecord<K, V> record, ProcessingContext context) throws Exception;

    /**
     * Processing context providing metadata about the current processing attempt
     */
    class ProcessingContext {
        private final int attemptNumber;
        private final long originalTimestamp;
        private final Headers headers;
        private final String topicName;
        private final int partition;
        private final long offset;

        public ProcessingContext(int attemptNumber, long originalTimestamp, Headers headers,
                               String topicName, int partition, long offset) {
            this.attemptNumber = attemptNumber;
            this.originalTimestamp = originalTimestamp;
            this.headers = headers;
            this.topicName = topicName;
            this.partition = partition;
            this.offset = offset;
        }

        /**
         * Get the current attempt number (0 for first attempt, 1+ for retries)
         */
        public int getAttemptNumber() {
            return attemptNumber;
        }

        /**
         * Get the original message timestamp
         */
        public long getOriginalTimestamp() {
            return originalTimestamp;
        }

        /**
         * Get the message headers (including retry metadata)
         */
        public Headers getHeaders() {
            return headers;
        }

        /**
         * Get the topic name
         */
        public String getTopicName() {
            return topicName;
        }

        /**
         * Get the partition number
         */
        public int getPartition() {
            return partition;
        }

        /**
         * Get the message offset
         */
        public long getOffset() {
            return offset;
        }

        /**
         * Check if this is a retry attempt
         */
        public boolean isRetry() {
            return attemptNumber > 0;
        }

        /**
         * Get processing age (time since original message timestamp)
         */
        public long getProcessingAge() {
            return System.currentTimeMillis() - originalTimestamp;
        }

        @Override
        public String toString() {
            return String.format("ProcessingContext{topic='%s', partition=%d, offset=%d, attempt=%d, isRetry=%s}",
                               topicName, partition, offset, attemptNumber, isRetry());
        }
    }
}
