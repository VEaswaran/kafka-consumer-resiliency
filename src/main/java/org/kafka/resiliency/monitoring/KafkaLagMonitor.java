package org.kafka.resiliency.monitoring;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Monitors Kafka consumer lag and provides alerting capabilities
 * Implements monitoring patterns from AWS CloudWatch, DataDog, and New Relic
 */
@Component
public class KafkaLagMonitor {

    private static final Logger logger = LoggerFactory.getLogger(KafkaLagMonitor.class);

    private final KafkaResiliencyProperties properties;
    private final KafkaMetricsCollector metricsCollector;
    private final ScheduledExecutorService monitoringExecutor;
    private final Map<String, ConsumerLagInfo> consumerLagMap;
    private final Map<TopicPartition, Long> lastKnownOffsets;

    private AdminClient adminClient;

    public KafkaLagMonitor(KafkaResiliencyProperties properties,
                          KafkaMetricsCollector metricsCollector) {
        this.properties = properties;
        this.metricsCollector = metricsCollector;
        this.monitoringExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "kcr-lag-monitor");
            t.setDaemon(true);
            return t;
        });
        this.consumerLagMap = new ConcurrentHashMap<>();
        this.lastKnownOffsets = new ConcurrentHashMap<>();
    }

    @PostConstruct
    public void initialize() {
        try {
            this.adminClient = AdminClient.create(properties.getConsumer().getAdminClientProperties());

            // Start periodic lag monitoring
            monitoringExecutor.scheduleAtFixedRate(
                this::monitorLag,
                properties.getMonitoring().getLagCheckInterval().toSeconds(),
                properties.getMonitoring().getLagCheckInterval().toSeconds(),
                TimeUnit.SECONDS
            );

            logger.info("Kafka Lag Monitor initialized with check interval: {}",
                       properties.getMonitoring().getLagCheckInterval());
        } catch (Exception e) {
            logger.error("Failed to initialize Kafka Lag Monitor", e);
        }
    }

    @PreDestroy
    public void cleanup() {
        monitoringExecutor.shutdown();
        try {
            if (!monitoringExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                monitoringExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            monitoringExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        if (adminClient != null) {
            adminClient.close(Duration.ofSeconds(5));
        }
    }

    /**
     * Register a consumer group for lag monitoring
     */
    public void registerConsumerGroup(String consumerGroupId, Set<String> topics) {
        consumerLagMap.put(consumerGroupId, new ConsumerLagInfo(consumerGroupId, topics));
        logger.info("Registered consumer group for lag monitoring: {} with topics: {}",
                   consumerGroupId, topics);
    }

    /**
     * Unregister a consumer group from lag monitoring
     */
    public void unregisterConsumerGroup(String consumerGroupId) {
        consumerLagMap.remove(consumerGroupId);
        logger.info("Unregistered consumer group from lag monitoring: {}", consumerGroupId);
    }

    /**
     * Get current lag information for a consumer group
     */
    public ConsumerLagInfo getLagInfo(String consumerGroupId) {
        return consumerLagMap.get(consumerGroupId);
    }

    /**
     * Monitor lag for all registered consumer groups
     */
    private void monitorLag() {
        if (adminClient == null || consumerLagMap.isEmpty()) {
            return;
        }

        try {
            for (String consumerGroupId : consumerLagMap.keySet()) {
                monitorConsumerGroupLag(consumerGroupId);
            }
        } catch (Exception e) {
            logger.error("Error during lag monitoring", e);
        }
    }

    /**
     * Monitor lag for a specific consumer group
     */
    private void monitorConsumerGroupLag(String consumerGroupId) {
        try {
            // Get consumer group description
            DescribeConsumerGroupsResult groupsResult = adminClient.describeConsumerGroups(
                Collections.singleton(consumerGroupId)
            );
            ConsumerGroupDescription groupDescription = groupsResult.describedGroups()
                .get(consumerGroupId).get(30, TimeUnit.SECONDS);

            // Get current consumer offsets
            ListConsumerGroupOffsetsResult offsetsResult = adminClient.listConsumerGroupOffsets(
                consumerGroupId
            );
            Map<TopicPartition, OffsetAndMetadata> consumerOffsets = offsetsResult.partitionsToOffsetAndMetadata()
                .get(30, TimeUnit.SECONDS);

            // Get latest offsets for partitions
            Map<TopicPartition, OffsetSpec> latestOffsetSpecs = new ConcurrentHashMap<>();
            for (TopicPartition tp : consumerOffsets.keySet()) {
                latestOffsetSpecs.put(tp, OffsetSpec.latest());
            }

            Map<TopicPartition, Long> latestOffsets = adminClient.listOffsets(latestOffsetSpecs)
                .all().get(30, TimeUnit.SECONDS)
                .entrySet().stream()
                .collect(ConcurrentHashMap::new,
                        (map, entry) -> map.put(entry.getKey(), entry.getValue().offset()),
                        ConcurrentHashMap::putAll);

            // Calculate lag for each partition
            ConsumerLagInfo lagInfo = consumerLagMap.get(consumerGroupId);
            if (lagInfo != null) {
                updateLagInfo(lagInfo, consumerOffsets, latestOffsets, groupDescription);
            }

        } catch (Exception e) {
            logger.warn("Failed to monitor lag for consumer group: {}", consumerGroupId, e);
        }
    }

    /**
     * Update lag information for a consumer group
     */
    private void updateLagInfo(ConsumerLagInfo lagInfo,
                              Map<TopicPartition, OffsetAndMetadata> consumerOffsets,
                              Map<TopicPartition, Long> latestOffsets,
                              ConsumerGroupDescription groupDescription) {

        Map<TopicPartition, Long> partitionLags = new ConcurrentHashMap<>();
        long totalLag = 0;
        long maxPartitionLag = 0;

        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : consumerOffsets.entrySet()) {
            TopicPartition partition = entry.getKey();
            long consumerOffset = entry.getValue().offset();
            Long latestOffset = latestOffsets.get(partition);

            if (latestOffset != null) {
                long lag = Math.max(0, latestOffset - consumerOffset);
                partitionLags.put(partition, lag);
                totalLag += lag;
                maxPartitionLag = Math.max(maxPartitionLag, lag);

                // Record metrics for each topic
                metricsCollector.recordMessageLag(partition.topic(), lag);
            }
        }

        // Update lag info
        lagInfo.updateLag(partitionLags, totalLag, maxPartitionLag,
                         groupDescription.state().toString(), Instant.now());

        // Check for lag thresholds and log warnings
        checkLagThresholds(lagInfo);

        logger.debug("Lag monitoring completed for group: {} - Total lag: {}, Max partition lag: {}",
                    lagInfo.getConsumerGroupId(), totalLag, maxPartitionLag);
    }

    /**
     * Check lag against configured thresholds and generate alerts
     */
    private void checkLagThresholds(ConsumerLagInfo lagInfo) {
        long warningThreshold = properties.getMonitoring().getLagWarningThreshold();
        long criticalThreshold = properties.getMonitoring().getLagCriticalThreshold();

        if (lagInfo.getMaxPartitionLag() >= criticalThreshold) {
            logger.error("CRITICAL LAG ALERT: Consumer group {} has critical lag: {} messages",
                        lagInfo.getConsumerGroupId(), lagInfo.getMaxPartitionLag());
            // Here you could integrate with alerting systems like PagerDuty, Slack, etc.
        } else if (lagInfo.getMaxPartitionLag() >= warningThreshold) {
            logger.warn("LAG WARNING: Consumer group {} has high lag: {} messages",
                       lagInfo.getConsumerGroupId(), lagInfo.getMaxPartitionLag());
        }
    }

    /**
     * Consumer lag information data class
     */
    public static class ConsumerLagInfo {
        private final String consumerGroupId;
        private final Set<String> topics;
        private volatile Map<TopicPartition, Long> partitionLags;
        private volatile long totalLag;
        private volatile long maxPartitionLag;
        private volatile String consumerGroupState;
        private volatile Instant lastUpdated;

        public ConsumerLagInfo(String consumerGroupId, Set<String> topics) {
            this.consumerGroupId = consumerGroupId;
            this.topics = topics;
            this.partitionLags = new ConcurrentHashMap<>();
            this.totalLag = 0;
            this.maxPartitionLag = 0;
            this.consumerGroupState = "UNKNOWN";
            this.lastUpdated = Instant.now();
        }

        public void updateLag(Map<TopicPartition, Long> partitionLags, long totalLag,
                             long maxPartitionLag, String state, Instant timestamp) {
            this.partitionLags = partitionLags;
            this.totalLag = totalLag;
            this.maxPartitionLag = maxPartitionLag;
            this.consumerGroupState = state;
            this.lastUpdated = timestamp;
        }

        // Getters
        public String getConsumerGroupId() { return consumerGroupId; }
        public Set<String> getTopics() { return topics; }
        public Map<TopicPartition, Long> getPartitionLags() { return partitionLags; }
        public long getTotalLag() { return totalLag; }
        public long getMaxPartitionLag() { return maxPartitionLag; }
        public String getConsumerGroupState() { return consumerGroupState; }
        public Instant getLastUpdated() { return lastUpdated; }

        public boolean isHealthy(long warningThreshold) {
            return maxPartitionLag < warningThreshold;
        }
    }

    /**
     * Get total lag for a specific consumer group
     */
    public long getTotalLag(String consumerGroupId) {
        ConsumerLagInfo lagInfo = consumerLagMap.get(consumerGroupId);
        return lagInfo != null ? lagInfo.getTotalLag() : 0L;
    }

    /**
     * Get topic-specific lags for a consumer group
     */
    public Map<String, Long> getTopicLags(String consumerGroupId) {
        ConsumerLagInfo lagInfo = consumerLagMap.get(consumerGroupId);
        if (lagInfo == null) {
            return new HashMap<>();
        }

        Map<String, Long> topicLags = new HashMap<>();
        Map<TopicPartition, Long> partitionLags = lagInfo.getPartitionLags();

        // Aggregate partition lags by topic
        for (Map.Entry<TopicPartition, Long> entry : partitionLags.entrySet()) {
            String topic = entry.getKey().topic();
            Long lag = entry.getValue();
            topicLags.merge(topic, lag, Long::sum);
        }

        return topicLags;
    }

    /**
     * Get all consumer groups being monitored
     */
    public Set<String> getMonitoredConsumerGroups() {
        return new HashSet<>(consumerLagMap.keySet());
    }

    /**
     * Get lag information for all consumer groups
     */
    public Map<String, ConsumerLagInfo> getAllConsumerLagInfo() {
        return new HashMap<>(consumerLagMap);
    }
}
