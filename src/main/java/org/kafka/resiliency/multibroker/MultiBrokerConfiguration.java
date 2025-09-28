package org.kafka.resiliency.multibroker;

import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.HashMap;

/**
 * Configuration for multiple broker platforms
 * Supports Confluent Kafka, Azure Event Hub, Enterprise Service Bus, and more
 */
@Component
@ConfigurationProperties(prefix = "kcr.multi-broker")
public class MultiBrokerConfiguration {

    private boolean enabled = false;
    private String primaryBroker = "confluent-kafka";
    private Duration failoverTimeout = Duration.ofSeconds(30);
    private Duration healthCheckInterval = Duration.ofSeconds(15);
    private int maxRetryAttempts = 3;
    private List<BrokerConfig> brokers = new ArrayList<>();

    /**
     * Individual broker configuration
     */
    public static class BrokerConfig {
        private String name;
        private BrokerPlatform platform;
        private String bootstrapServers;
        private int priority = 1; // Lower number = higher priority
        private boolean enabled = true;
        private Map<String, String> properties = new HashMap<>();
        private List<TopicMapping> topics = new ArrayList<>();
        private ConnectionConfig connection = new ConnectionConfig();
        private SecurityConfig security = new SecurityConfig();

        // Getters and setters
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }

        public BrokerPlatform getPlatform() { return platform; }
        public void setPlatform(BrokerPlatform platform) { this.platform = platform; }

        public String getBootstrapServers() { return bootstrapServers; }
        public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

        public int getPriority() { return priority; }
        public void setPriority(int priority) { this.priority = priority; }

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public Map<String, String> getProperties() { return properties; }
        public void setProperties(Map<String, String> properties) { this.properties = properties; }

        public List<TopicMapping> getTopics() { return topics; }
        public void setTopics(List<TopicMapping> topics) { this.topics = topics; }

        public ConnectionConfig getConnection() { return connection; }
        public void setConnection(ConnectionConfig connection) { this.connection = connection; }

        public SecurityConfig getSecurity() { return security; }
        public void setSecurity(SecurityConfig security) { this.security = security; }
    }

    /**
     * Topic mapping configuration for cross-platform topic routing
     */
    public static class TopicMapping {
        private String logicalTopicName;
        private String physicalTopicName;
        private List<String> consumerGroups = new ArrayList<>();
        private boolean failoverEnabled = true;
        private int partitions = 1;

        // Getters and setters
        public String getLogicalTopicName() { return logicalTopicName; }
        public void setLogicalTopicName(String logicalTopicName) { this.logicalTopicName = logicalTopicName; }

        public String getPhysicalTopicName() { return physicalTopicName; }
        public void setPhysicalTopicName(String physicalTopicName) { this.physicalTopicName = physicalTopicName; }

        public List<String> getConsumerGroups() { return consumerGroups; }
        public void setConsumerGroups(List<String> consumerGroups) { this.consumerGroups = consumerGroups; }

        public boolean isFailoverEnabled() { return failoverEnabled; }
        public void setFailoverEnabled(boolean failoverEnabled) { this.failoverEnabled = failoverEnabled; }

        public int getPartitions() { return partitions; }
        public void setPartitions(int partitions) { this.partitions = partitions; }
    }

    /**
     * Connection-specific configuration
     */
    public static class ConnectionConfig {
        private Duration connectionTimeout = Duration.ofSeconds(30);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private Duration sessionTimeout = Duration.ofSeconds(30);
        private int maxPollRecords = 500;
        private Duration pollTimeout = Duration.ofSeconds(5);
        private int reconnectBackoffMs = 50;
        private int reconnectBackoffMaxMs = 1000;

        // Getters and setters
        public Duration getConnectionTimeout() { return connectionTimeout; }
        public void setConnectionTimeout(Duration connectionTimeout) { this.connectionTimeout = connectionTimeout; }

        public Duration getRequestTimeout() { return requestTimeout; }
        public void setRequestTimeout(Duration requestTimeout) { this.requestTimeout = requestTimeout; }

        public Duration getSessionTimeout() { return sessionTimeout; }
        public void setSessionTimeout(Duration sessionTimeout) { this.sessionTimeout = sessionTimeout; }

        public int getMaxPollRecords() { return maxPollRecords; }
        public void setMaxPollRecords(int maxPollRecords) { this.maxPollRecords = maxPollRecords; }

        public Duration getPollTimeout() { return pollTimeout; }
        public void setPollTimeout(Duration pollTimeout) { this.pollTimeout = pollTimeout; }

        public int getReconnectBackoffMs() { return reconnectBackoffMs; }
        public void setReconnectBackoffMs(int reconnectBackoffMs) { this.reconnectBackoffMs = reconnectBackoffMs; }

        public int getReconnectBackoffMaxMs() { return reconnectBackoffMaxMs; }
        public void setReconnectBackoffMaxMs(int reconnectBackoffMaxMs) { this.reconnectBackoffMaxMs = reconnectBackoffMaxMs; }
    }

    /**
     * Security configuration for different platforms
     */
    public static class SecurityConfig {
        private String protocol = "SASL_SSL";
        private String mechanism = "PLAIN";
        private String username;
        private String password;
        private String connectionString; // For Azure Event Hub
        private String keystore;
        private String keystorePassword;
        private String truststore;
        private String truststorePassword;
        private Map<String, String> additionalProperties = new HashMap<>();

        // Getters and setters
        public String getProtocol() { return protocol; }
        public void setProtocol(String protocol) { this.protocol = protocol; }

        public String getMechanism() { return mechanism; }
        public void setMechanism(String mechanism) { this.mechanism = mechanism; }

        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }

        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }

        public String getConnectionString() { return connectionString; }
        public void setConnectionString(String connectionString) { this.connectionString = connectionString; }

        public String getKeystore() { return keystore; }
        public void setKeystore(String keystore) { this.keystore = keystore; }

        public String getKeystorePassword() { return keystorePassword; }
        public void setKeystorePassword(String keystorePassword) { this.keystorePassword = keystorePassword; }

        public String getTruststore() { return truststore; }
        public void setTruststore(String truststore) { this.truststore = truststore; }

        public String getTruststorePassword() { return truststorePassword; }
        public void setTruststorePassword(String truststorePassword) { this.truststorePassword = truststorePassword; }

        public Map<String, String> getAdditionalProperties() { return additionalProperties; }
        public void setAdditionalProperties(Map<String, String> additionalProperties) { this.additionalProperties = additionalProperties; }
    }

    // Main configuration getters and setters
    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public String getPrimaryBroker() { return primaryBroker; }
    public void setPrimaryBroker(String primaryBroker) { this.primaryBroker = primaryBroker; }

    public Duration getFailoverTimeout() { return failoverTimeout; }
    public void setFailoverTimeout(Duration failoverTimeout) { this.failoverTimeout = failoverTimeout; }

    public Duration getHealthCheckInterval() { return healthCheckInterval; }
    public void setHealthCheckInterval(Duration healthCheckInterval) { this.healthCheckInterval = healthCheckInterval; }

    public int getMaxRetryAttempts() { return maxRetryAttempts; }
    public void setMaxRetryAttempts(int maxRetryAttempts) { this.maxRetryAttempts = maxRetryAttempts; }

    public List<BrokerConfig> getBrokers() { return brokers; }
    public void setBrokers(List<BrokerConfig> brokers) { this.brokers = brokers; }
}
