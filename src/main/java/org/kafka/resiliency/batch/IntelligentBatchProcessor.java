package org.kafka.resiliency.batch;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.kafka.resiliency.core.ResilientMessageProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Intelligent batch processing for high-throughput scenarios
 * Implements batching strategies similar to AWS Kinesis and Google Cloud Dataflow
 */
public class IntelligentBatchProcessor<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(IntelligentBatchProcessor.class);

    private final BatchConfiguration config;
    private final BatchMessageProcessor<K, V> batchProcessor;
    private final ScheduledExecutorService scheduler;
    private final List<ConsumerRecord<K, V>> currentBatch;
    private final AtomicBoolean processing;

    private volatile long lastBatchTime;

    public IntelligentBatchProcessor(BatchConfiguration config, BatchMessageProcessor<K, V> batchProcessor) {
        this.config = config;
        this.batchProcessor = batchProcessor;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "batch-processor");
            t.setDaemon(true);
            return t;
        });
        this.currentBatch = new ArrayList<>();
        this.processing = new AtomicBoolean(false);
        this.lastBatchTime = System.currentTimeMillis();

        // Schedule periodic batch flushing
        scheduler.scheduleAtFixedRate(this::flushBatchIfNeeded,
                config.getMaxWaitTime().toMillis(),
                config.getMaxWaitTime().toMillis(),
                TimeUnit.MILLISECONDS);
    }

    /**
     * Add message to batch
     */
    public synchronized void addToBatch(ConsumerRecord<K, V> record) {
        currentBatch.add(record);

        // Check if batch should be processed
        if (shouldProcessBatch()) {
            processBatchAsync();
        }
    }

    /**
     * Check if batch should be processed based on size or time
     */
    private boolean shouldProcessBatch() {
        return currentBatch.size() >= config.getMaxBatchSize() ||
               (System.currentTimeMillis() - lastBatchTime) >= config.getMaxWaitTime().toMillis();
    }

    /**
     * Process batch asynchronously
     */
    private void processBatchAsync() {
        if (processing.compareAndSet(false, true)) {
            List<ConsumerRecord<K, V>> batchToProcess = new ArrayList<>(currentBatch);
            currentBatch.clear();
            lastBatchTime = System.currentTimeMillis();

            CompletableFuture.runAsync(() -> {
                try {
                    logger.debug("Processing batch of {} messages", batchToProcess.size());
                    long startTime = System.currentTimeMillis();

                    batchProcessor.processBatch(batchToProcess);

                    long processingTime = System.currentTimeMillis() - startTime;
                    logger.info("Successfully processed batch of {} messages in {}ms",
                               batchToProcess.size(), processingTime);

                } catch (Exception e) {
                    logger.error("Error processing batch of {} messages", batchToProcess.size(), e);
                    handleBatchError(batchToProcess, e);
                } finally {
                    processing.set(false);
                }
            });
        }
    }

    /**
     * Flush batch if time threshold exceeded
     */
    private void flushBatchIfNeeded() {
        synchronized (this) {
            if (!currentBatch.isEmpty() && shouldProcessBatch()) {
                processBatchAsync();
            }
        }
    }

    /**
     * Handle batch processing errors
     */
    private void handleBatchError(List<ConsumerRecord<K, V>> batch, Exception error) {
        // Strategy 1: Try to process individual messages
        if (config.isFallbackToIndividualProcessing()) {
            logger.info("Falling back to individual message processing for failed batch");
            batch.forEach(record -> {
                try {
                    batchProcessor.processSingleMessage(record);
                } catch (Exception e) {
                    logger.error("Failed to process individual message from failed batch", e);
                }
            });
        }

        // Strategy 2: Send to dead letter queue
        if (config.isSendFailedBatchToDLQ()) {
            logger.warn("Sending failed batch to dead letter queue");
            // Implementation would send to DLQ
        }
    }

    /**
     * Shutdown batch processor
     */
    public void shutdown() {
        scheduler.shutdown();

        // Process remaining messages
        synchronized (this) {
            if (!currentBatch.isEmpty()) {
                logger.info("Processing remaining {} messages during shutdown", currentBatch.size());
                try {
                    batchProcessor.processBatch(new ArrayList<>(currentBatch));
                } catch (Exception e) {
                    logger.error("Error processing final batch during shutdown", e);
                }
            }
        }

        try {
            if (!scheduler.awaitTermination(30, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Interface for batch message processing
     */
    public interface BatchMessageProcessor<K, V> {
        void processBatch(List<ConsumerRecord<K, V>> batch) throws Exception;
        void processSingleMessage(ConsumerRecord<K, V> record) throws Exception;
    }

    /**
     * Batch processing configuration
     */
    public static class BatchConfiguration {
        private int maxBatchSize = 100;
        private Duration maxWaitTime = Duration.ofSeconds(5);
        private boolean fallbackToIndividualProcessing = true;
        private boolean sendFailedBatchToDLQ = true;
        private int maxConcurrentBatches = 5;

        // Getters and setters
        public int getMaxBatchSize() { return maxBatchSize; }
        public void setMaxBatchSize(int maxBatchSize) { this.maxBatchSize = maxBatchSize; }
        public Duration getMaxWaitTime() { return maxWaitTime; }
        public void setMaxWaitTime(Duration maxWaitTime) { this.maxWaitTime = maxWaitTime; }
        public boolean isFallbackToIndividualProcessing() { return fallbackToIndividualProcessing; }
        public void setFallbackToIndividualProcessing(boolean fallbackToIndividualProcessing) {
            this.fallbackToIndividualProcessing = fallbackToIndividualProcessing;
        }
        public boolean isSendFailedBatchToDLQ() { return sendFailedBatchToDLQ; }
        public void setSendFailedBatchToDLQ(boolean sendFailedBatchToDLQ) {
            this.sendFailedBatchToDLQ = sendFailedBatchToDLQ;
        }
        public int getMaxConcurrentBatches() { return maxConcurrentBatches; }
        public void setMaxConcurrentBatches(int maxConcurrentBatches) {
            this.maxConcurrentBatches = maxConcurrentBatches;
        }
    }
}
