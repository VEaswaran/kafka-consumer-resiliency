package org.kafka.resiliency.multibroker;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Multi-broker connection manager supporting multiple platforms:
 * - Confluent Kafka
 * - Azure Event Hub
 * - Enterprise Service Bus
 * - Standard Apache Kafka
 * - AWS MSK
 */
@Component
public class MultiBrokerConnectionManager {

    private static final Logger logger = LoggerFactory.getLogger(MultiBrokerConnectionManager.class);

    private final MultiBrokerConfiguration config;
    private final KafkaMetricsCollector metricsCollector;
    private final ScheduledExecutorService healthCheckExecutor;
    private final Map<String, BrokerConnection> brokerConnections;
    private final AtomicReference<String> activeBroker;
    private final AtomicBoolean initialized = new AtomicBoolean(false);

    public MultiBrokerConnectionManager(MultiBrokerConfiguration config,
                                      KafkaMetricsCollector metricsCollector) {
        this.config = config;
        this.metricsCollector = metricsCollector;
        this.healthCheckExecutor = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "multi-broker-health-check");
            t.setDaemon(true);
            return t;
        });
        this.brokerConnections = new ConcurrentHashMap<>();
        this.activeBroker = new AtomicReference<>();
    }

    @PostConstruct
    public void initialize() {
        if (!config.isEnabled()) {
            logger.info("Multi-broker support is disabled");
            return;
        }

        logger.info("Initializing Multi-broker Connection Manager");
        logger.info("Primary broker: {}, Total brokers: {}",
                   config.getPrimaryBroker(), config.getBrokers().size());

        try {
            initializeBrokerConnections();
            startHealthChecking();
            selectActiveBroker();
            initialized.set(true);

            logger.info("Multi-broker Connection Manager initialized successfully");
        } catch (Exception e) {
            logger.error("Failed to initialize Multi-broker Connection Manager", e);
            throw new RuntimeException("Multi-broker initialization failed", e);
        }
    }

    private void initializeBrokerConnections() {
        for (MultiBrokerConfiguration.BrokerConfig brokerConfig : config.getBrokers()) {
            if (!brokerConfig.isEnabled()) {
                logger.info("Skipping disabled broker: {}", brokerConfig.getName());
                continue;
            }

            try {
                BrokerConnection connection = createBrokerConnection(brokerConfig);
                brokerConnections.put(brokerConfig.getName(), connection);
                logger.info("Initialized connection for broker: {} ({})",
                           brokerConfig.getName(), brokerConfig.getPlatform().getDisplayName());
            } catch (Exception e) {
                logger.error("Failed to initialize broker connection: {}", brokerConfig.getName(), e);
                // Continue with other brokers even if one fails
            }
        }
    }

    private BrokerConnection createBrokerConnection(MultiBrokerConfiguration.BrokerConfig brokerConfig) {
        Properties connectionProperties = buildConnectionProperties(brokerConfig);

        return new BrokerConnection(
            brokerConfig.getName(),
            brokerConfig.getPlatform(),
            brokerConfig.getBootstrapServers(),
            connectionProperties,
            brokerConfig.getPriority(),
            brokerConfig.getTopics()
        );
    }

    private Properties buildConnectionProperties(MultiBrokerConfiguration.BrokerConfig brokerConfig) {
        Properties props = new Properties();

        // Basic Kafka properties
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokerConfig.getBootstrapServers());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Connection timeouts
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG,
                 brokerConfig.getConnection().getSessionTimeout().toMillis());
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG,
                 brokerConfig.getConnection().getRequestTimeout().toMillis());
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
                 brokerConfig.getConnection().getMaxPollRecords());
        props.put(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG,
                 brokerConfig.getConnection().getReconnectBackoffMs());
        props.put(ConsumerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG,
                 brokerConfig.getConnection().getReconnectBackoffMaxMs());

        // Platform-specific configurations
        switch (brokerConfig.getPlatform()) {
            case CONFLUENT_KAFKA:
                configureConfluentKafka(props, brokerConfig);
                break;
            case AZURE_EVENT_HUB:
                configureAzureEventHub(props, brokerConfig);
                break;
            case ENTERPRISE_SERVICE_BUS:
                configureEnterpriseServiceBus(props, brokerConfig);
                break;
            case AWS_MSK:
                configureAwsMsk(props, brokerConfig);
                break;
            case APACHE_KAFKA:
                configureApacheKafka(props, brokerConfig);
                break;
        }

        // Add custom properties
        props.putAll(brokerConfig.getProperties());

        return props;
    }

    private void configureConfluentKafka(Properties props, MultiBrokerConfiguration.BrokerConfig config) {
        props.put("security.protocol", config.getSecurity().getProtocol());
        props.put("sasl.mechanism", config.getSecurity().getMechanism());

        if (config.getSecurity().getUsername() != null && config.getSecurity().getPassword() != null) {
            props.put("sasl.jaas.config", String.format(
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";",
                config.getSecurity().getUsername(), config.getSecurity().getPassword()));
        }

        // Confluent-specific optimizations
        props.put("client.dns.lookup", "use_all_dns_ips");
        props.put("acks", "all");
        props.put("retries", Integer.MAX_VALUE);

        logger.debug("Configured Confluent Kafka properties for broker: {}", config.getName());
    }

    private void configureAzureEventHub(Properties props, MultiBrokerConfiguration.BrokerConfig config) {
        // Azure Event Hub uses Kafka protocol but has specific requirements
        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.mechanism", "PLAIN");

        if (config.getSecurity().getConnectionString() != null) {
            // Parse connection string for Azure Event Hub
            String connectionString = config.getSecurity().getConnectionString();
            props.put("sasl.jaas.config", String.format(
                "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$ConnectionString\" password=\"%s\";",
                connectionString));
        }

        // Azure Event Hub specific settings
        props.put("request.timeout.ms", "60000");
        props.put("group.id", "$Default");

        logger.debug("Configured Azure Event Hub properties for broker: {}", config.getName());
    }

    private void configureEnterpriseServiceBus(Properties props, MultiBrokerConfiguration.BrokerConfig config) {
        // Enterprise Service Bus configuration
        props.put("security.protocol", config.getSecurity().getProtocol());
        props.put("sasl.mechanism", config.getSecurity().getMechanism());

        if (config.getSecurity().getKeystore() != null) {
            props.put("ssl.keystore.location", config.getSecurity().getKeystore());
            props.put("ssl.keystore.password", config.getSecurity().getKeystorePassword());
        }

        if (config.getSecurity().getTruststore() != null) {
            props.put("ssl.truststore.location", config.getSecurity().getTruststore());
            props.put("ssl.truststore.password", config.getSecurity().getTruststorePassword());
        }

        // Enterprise-specific settings
        props.put("enable.auto.commit", "false");
        props.put("auto.offset.reset", "earliest");

        logger.debug("Configured Enterprise Service Bus properties for broker: {}", config.getName());
    }

    private void configureAwsMsk(Properties props, MultiBrokerConfiguration.BrokerConfig config) {
        // AWS MSK configuration
        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.mechanism", "AWS_MSK_IAM");
        props.put("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required;");
        props.put("sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler");

        // AWS MSK optimizations
        props.put("retries", 10);
        props.put("retry.backoff.ms", 1000);

        logger.debug("Configured AWS MSK properties for broker: {}", config.getName());
    }

    private void configureApacheKafka(Properties props, MultiBrokerConfiguration.BrokerConfig config) {
        // Standard Apache Kafka configuration
        if (config.getSecurity().getProtocol() != null) {
            props.put("security.protocol", config.getSecurity().getProtocol());
        }

        if (config.getSecurity().getMechanism() != null) {
            props.put("sasl.mechanism", config.getSecurity().getMechanism());
        }

        logger.debug("Configured Apache Kafka properties for broker: {}", config.getName());
    }

    private void startHealthChecking() {
        healthCheckExecutor.scheduleWithFixedDelay(
            this::performHealthChecks,
            0,
            config.getHealthCheckInterval().getSeconds(),
            TimeUnit.SECONDS
        );

        logger.info("Started health checking with interval: {}", config.getHealthCheckInterval());
    }

    private void performHealthChecks() {
        for (BrokerConnection connection : brokerConnections.values()) {
            try {
                boolean isHealthy = checkBrokerHealth(connection);
                connection.setHealthy(isHealthy);

                if (!isHealthy && connection.getBrokerName().equals(activeBroker.get())) {
                    logger.warn("Active broker {} is unhealthy, initiating failover", connection.getBrokerName());
                    handleBrokerFailover();
                }

                metricsCollector.recordConnectionStatus(connection.getBrokerName(), isHealthy);
            } catch (Exception e) {
                logger.error("Health check failed for broker: {}", connection.getBrokerName(), e);
                connection.setHealthy(false);
            }
        }
    }

    private boolean checkBrokerHealth(BrokerConnection connection) {
        try {
            // Implement platform-specific health check
            switch (connection.getPlatform()) {
                case CONFLUENT_KAFKA:
                case APACHE_KAFKA:
                    return checkKafkaHealth(connection);
                case AZURE_EVENT_HUB:
                    return checkAzureEventHubHealth(connection);
                case ENTERPRISE_SERVICE_BUS:
                    return checkEnterpriseServiceBusHealth(connection);
                case AWS_MSK:
                    return checkAwsMskHealth(connection);
                default:
                    return false;
            }
        } catch (Exception e) {
            logger.debug("Health check exception for broker {}: {}", connection.getBrokerName(), e.getMessage());
            return false;
        }
    }

    private boolean checkKafkaHealth(BrokerConnection connection) {
        // Implement Kafka-specific health check
        // This is a simplified version - you would implement actual connection testing
        return connection.getBootstrapServers() != null && !connection.getBootstrapServers().isEmpty();
    }

    private boolean checkAzureEventHubHealth(BrokerConnection connection) {
        // Implement Azure Event Hub specific health check
        return connection.getBootstrapServers() != null && !connection.getBootstrapServers().isEmpty();
    }

    private boolean checkEnterpriseServiceBusHealth(BrokerConnection connection) {
        // Implement Enterprise Service Bus specific health check
        return connection.getBootstrapServers() != null && !connection.getBootstrapServers().isEmpty();
    }

    private boolean checkAwsMskHealth(BrokerConnection connection) {
        // Implement AWS MSK specific health check
        return connection.getBootstrapServers() != null && !connection.getBootstrapServers().isEmpty();
    }

    private void selectActiveBroker() {
        String currentActive = activeBroker.get();

        // Find the highest priority healthy broker
        BrokerConnection bestBroker = brokerConnections.values().stream()
            .filter(BrokerConnection::isHealthy)
            .min(Comparator.comparing(BrokerConnection::getPriority))
            .orElse(null);

        if (bestBroker != null) {
            String newActive = bestBroker.getBrokerName();
            if (!newActive.equals(currentActive)) {
                activeBroker.set(newActive);
                logger.info("Active broker changed: {} -> {}", currentActive, newActive);
                metricsCollector.recordScalingAction("broker-failover", "switch",
                                                    currentActive != null ? 1 : 0, 1);
            }
        } else {
            logger.error("No healthy brokers available!");
            activeBroker.set(null);
        }
    }

    private void handleBrokerFailover() {
        logger.info("Handling broker failover...");
        selectActiveBroker();

        String newActive = activeBroker.get();
        if (newActive != null) {
            logger.info("Failover completed. New active broker: {}", newActive);
        } else {
            logger.error("Failover failed. No healthy brokers available.");
        }
    }

    public String getActiveBroker() {
        return activeBroker.get();
    }

    public BrokerConnection getActiveBrokerConnection() {
        String active = activeBroker.get();
        return active != null ? brokerConnections.get(active) : null;
    }

    public Map<String, BrokerConnection> getAllBrokerConnections() {
        return new HashMap<>(brokerConnections);
    }

    public boolean isInitialized() {
        return initialized.get();
    }

    /**
     * Get the count of active (healthy) brokers
     * Used by AI agents for system analysis
     */
    public int getActiveBrokerCount() {
        return (int) brokerConnections.values().stream()
            .filter(BrokerConnection::isHealthy)
            .count();
    }

    /**
     * Get health status of all brokers
     * Used by AI agents for intelligent decision making
     */
    public Map<String, String> getBrokerHealthStatus() {
        Map<String, String> healthStatus = new HashMap<>();

        for (BrokerConnection connection : brokerConnections.values()) {
            String status = connection.isHealthy() ? "HEALTHY" : "UNHEALTHY";
            healthStatus.put(connection.getBrokerName(), status);
        }

        return healthStatus;
    }

    @PreDestroy
    public void shutdown() {
        logger.info("Shutting down Multi-broker Connection Manager");

        healthCheckExecutor.shutdown();
        try {
            if (!healthCheckExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                healthCheckExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            healthCheckExecutor.shutdownNow();
        }

        brokerConnections.clear();
        logger.info("Multi-broker Connection Manager shutdown completed");
    }

    /**
     * Represents a connection to a specific broker platform
     */
    public static class BrokerConnection {
        private final String brokerName;
        private final BrokerPlatform platform;
        private final String bootstrapServers;
        private final Properties connectionProperties;
        private final int priority;
        private final List<MultiBrokerConfiguration.TopicMapping> topics;
        private volatile boolean healthy = false;
        private volatile Instant lastHealthCheck = Instant.now();

        public BrokerConnection(String brokerName, BrokerPlatform platform, String bootstrapServers,
                              Properties connectionProperties, int priority,
                              List<MultiBrokerConfiguration.TopicMapping> topics) {
            this.brokerName = brokerName;
            this.platform = platform;
            this.bootstrapServers = bootstrapServers;
            this.connectionProperties = connectionProperties;
            this.priority = priority;
            this.topics = topics;
        }

        // Getters and setters
        public String getBrokerName() { return brokerName; }
        public BrokerPlatform getPlatform() { return platform; }
        public String getBootstrapServers() { return bootstrapServers; }
        public Properties getConnectionProperties() { return connectionProperties; }
        public int getPriority() { return priority; }
        public List<MultiBrokerConfiguration.TopicMapping> getTopics() { return topics; }
        public boolean isHealthy() { return healthy; }
        public void setHealthy(boolean healthy) {
            this.healthy = healthy;
            this.lastHealthCheck = Instant.now();
        }
        public Instant getLastHealthCheck() { return lastHealthCheck; }
    }
}
