package org.kafka.resiliency.health;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Health indicator for Kafka Consumer Resiliency Library
 * Implements comprehensive health checks following Spring Boot Actuator patterns
 * and enterprise monitoring standards from AWS CloudWatch and Google Cloud
 */
@Component
public class KafkaHealthIndicator implements HealthIndicator {

    private static final Logger logger = LoggerFactory.getLogger(KafkaHealthIndicator.class);

    private final KafkaResiliencyProperties properties;
    private final KafkaMetricsCollector metricsCollector;
    private final Map<String, TopicHealthStatus> topicHealthMap;
    private final Map<String, Instant> lastHealthCheckMap;

    private AdminClient adminClient;
    private volatile boolean kafkaClusterHealthy = true;
    private volatile Instant lastClusterHealthCheck = Instant.now();

    public KafkaHealthIndicator(KafkaResiliencyProperties properties,
                              KafkaMetricsCollector metricsCollector) {
        this.properties = properties;
        this.metricsCollector = metricsCollector;
        this.topicHealthMap = new ConcurrentHashMap<>();
        this.lastHealthCheckMap = new ConcurrentHashMap<>();
    }

    @PostConstruct
    public void initialize() {
        // Initialize admin client for cluster health checks
        try {
            this.adminClient = AdminClient.create(properties.getConsumer().getAdminClientProperties());
            logger.info("Kafka Health Indicator initialized successfully");
        } catch (Exception e) {
            logger.error("Failed to initialize Kafka Health Indicator", e);
        }
    }

    @PreDestroy
    public void cleanup() {
        if (adminClient != null) {
            adminClient.close(Duration.ofSeconds(5));
        }
    }

    @Override
    public Health health() {
        try {
            Health.Builder healthBuilder = Health.up();

            // Check overall cluster health
            boolean clusterHealthy = checkClusterHealth();

            // Check individual topic health
            Map<String, Object> topicHealthDetails = checkTopicHealth();

            // Determine overall health status
            boolean overallHealthy = clusterHealthy && isAllTopicsHealthy();

            if (overallHealthy) {
                healthBuilder.up();
            } else {
                healthBuilder.down();
            }

            // Add detailed health information
            healthBuilder
                .withDetail("cluster_healthy", clusterHealthy)
                .withDetail("last_cluster_check", lastClusterHealthCheck.toString())
                .withDetail("topics", topicHealthDetails)
                .withDetail("total_topics", topicHealthMap.size())
                .withDetail("healthy_topics", getHealthyTopicCount())
                .withDetail("unhealthy_topics", getUnhealthyTopicCount());

            // Record health check metrics
            metricsCollector.recordHealthCheck("cluster", overallHealthy);

            return healthBuilder.build();

        } catch (Exception e) {
            logger.error("Error during health check", e);
            metricsCollector.recordHealthCheck("cluster", false);
            return Health.down()
                .withDetail("error", e.getMessage())
                .withDetail("error_type", e.getClass().getSimpleName())
                .build();
        }
    }

    /**
     * Check the health of the Kafka cluster
     */
    private boolean checkClusterHealth() {
        if (adminClient == null) {
            return false;
        }

        try {
            // Check if we can connect to the cluster and get basic info
            DescribeClusterResult clusterResult = adminClient.describeCluster();
            String clusterId = clusterResult.clusterId().get(5, TimeUnit.SECONDS);
            int nodeCount = clusterResult.nodes().get(5, TimeUnit.SECONDS).size();

            kafkaClusterHealthy = clusterId != null && nodeCount > 0;
            lastClusterHealthCheck = Instant.now();

            logger.debug("Cluster health check completed - healthy: {}, nodes: {}",
                        kafkaClusterHealthy, nodeCount);

            return kafkaClusterHealthy;

        } catch (Exception e) {
            logger.warn("Cluster health check failed", e);
            kafkaClusterHealthy = false;
            lastClusterHealthCheck = Instant.now();
            return false;
        }
    }

    /**
     * Check the health of individual topics
     */
    private Map<String, Object> checkTopicHealth() {
        Map<String, Object> topicDetails = new ConcurrentHashMap<>();

        for (String topicName : topicHealthMap.keySet()) {
            TopicHealthStatus status = checkIndividualTopicHealth(topicName);
            topicHealthMap.put(topicName, status);
            lastHealthCheckMap.put(topicName, Instant.now());

            Map<String, Object> topicInfo = Map.of(
                "healthy", status.isHealthy(),
                "partition_count", status.getPartitionCount(),
                "replication_factor", status.getReplicationFactor(),
                "last_check", status.getLastCheckTime().toString(),
                "error", status.getError() != null ? status.getError() : "none"
            );

            topicDetails.put(topicName, topicInfo);

            // Record topic-specific health metrics
            metricsCollector.recordHealthCheck(topicName, status.isHealthy());
        }

        return topicDetails;
    }

    /**
     * Check health of an individual topic
     */
    private TopicHealthStatus checkIndividualTopicHealth(String topicName) {
        if (adminClient == null) {
            return new TopicHealthStatus(false, 0, 0, "Admin client not available", Instant.now());
        }

        try {
            DescribeTopicsResult topicsResult = adminClient.describeTopics(Set.of(topicName));
            TopicDescription description = topicsResult.topicNameValues().get(topicName).get(5, TimeUnit.SECONDS);

            int partitionCount = description.partitions().size();
            int replicationFactor = description.partitions().get(0).replicas().size();

            // Topic is healthy if it exists and has partitions
            boolean healthy = partitionCount > 0 && replicationFactor > 0;

            return new TopicHealthStatus(healthy, partitionCount, replicationFactor, null, Instant.now());

        } catch (Exception e) {
            logger.warn("Health check failed for topic: {}", topicName, e);
            return new TopicHealthStatus(false, 0, 0, e.getMessage(), Instant.now());
        }
    }

    /**
     * Register a topic for health monitoring
     */
    public void registerTopic(String topicName) {
        topicHealthMap.putIfAbsent(topicName,
            new TopicHealthStatus(true, 0, 0, null, Instant.now()));
        logger.info("Registered topic for health monitoring: {}", topicName);
    }

    /**
     * Unregister a topic from health monitoring
     */
    public void unregisterTopic(String topicName) {
        topicHealthMap.remove(topicName);
        lastHealthCheckMap.remove(topicName);
        logger.info("Unregistered topic from health monitoring: {}", topicName);
    }

    /**
     * Get health status for a specific topic
     */
    public TopicHealthStatus getTopicHealth(String topicName) {
        return topicHealthMap.get(topicName);
    }

    /**
     * Check if all topics are healthy
     */
    private boolean isAllTopicsHealthy() {
        return topicHealthMap.values().stream()
            .allMatch(TopicHealthStatus::isHealthy);
    }

    /**
     * Get count of healthy topics
     */
    private long getHealthyTopicCount() {
        return topicHealthMap.values().stream()
            .mapToLong(status -> status.isHealthy() ? 1 : 0)
            .sum();
    }

    /**
     * Get count of unhealthy topics
     */
    private long getUnhealthyTopicCount() {
        return topicHealthMap.values().stream()
            .mapToLong(status -> status.isHealthy() ? 0 : 1)
            .sum();
    }

    /**
     * Topic health status data class
     */
    public static class TopicHealthStatus {
        private final boolean healthy;
        private final int partitionCount;
        private final int replicationFactor;
        private final String error;
        private final Instant lastCheckTime;

        public TopicHealthStatus(boolean healthy, int partitionCount, int replicationFactor,
                               String error, Instant lastCheckTime) {
            this.healthy = healthy;
            this.partitionCount = partitionCount;
            this.replicationFactor = replicationFactor;
            this.error = error;
            this.lastCheckTime = lastCheckTime;
        }

        // Getters
        public boolean isHealthy() { return healthy; }
        public int getPartitionCount() { return partitionCount; }
        public int getReplicationFactor() { return replicationFactor; }
        public String getError() { return error; }
        public Instant getLastCheckTime() { return lastCheckTime; }
    }
}
