package org.kafka.resiliency.config;

import org.kafka.resiliency.multibroker.MultiBrokerConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Smart broker detection that automatically enables brokers based on available configuration
 * Only brokers with proper credentials/connection strings will be activated
 */
@Configuration
public class SmartBrokerDetectionConfiguration {

    private static final Logger logger = LoggerFactory.getLogger(SmartBrokerDetectionConfiguration.class);

    private final Environment environment;
    private final MultiBrokerConfiguration multiBrokerConfiguration;

    public SmartBrokerDetectionConfiguration(Environment environment,
                                           @Autowired(required = false) MultiBrokerConfiguration multiBrokerConfiguration) {
        this.environment = environment;
        this.multiBrokerConfiguration = multiBrokerConfiguration;
    }

    @PostConstruct
    public void configureSmarBrokerDetection() {
        if (multiBrokerConfiguration == null) {
            logger.debug("MultiBrokerConfiguration not available, skipping smart detection");
            return;
        }

        // Auto-detect and enable only properly configured brokers
        List<MultiBrokerConfiguration.BrokerConfig> enabledBrokers = detectConfiguredBrokers();
        multiBrokerConfiguration.setBrokers(enabledBrokers);

        // Enable multi-broker only if we have more than one properly configured broker
        boolean shouldEnable = enabledBrokers.size() > 1;
        multiBrokerConfiguration.setEnabled(shouldEnable);

        if (shouldEnable) {
            logger.info("🚀 Smart Broker Detection: Enabled multi-broker support with {} brokers", enabledBrokers.size());
            enabledBrokers.forEach(broker ->
                logger.info("   ✅ {} ({}): {}", broker.getName(), broker.getPlatform().getDisplayName(),
                           broker.isEnabled() ? "ENABLED" : "DISABLED"));
        } else {
            logger.info("📋 Smart Broker Detection: Single broker mode - {} brokers properly configured", enabledBrokers.size());
            if (enabledBrokers.size() == 1) {
                logger.info("   ✅ {} ({}): ENABLED", enabledBrokers.get(0).getName(),
                           enabledBrokers.get(0).getPlatform().getDisplayName());
            }
        }
    }

    private List<MultiBrokerConfiguration.BrokerConfig> detectConfiguredBrokers() {
        return List.of(
            detectConfluentKafka(),
            detectAzureEventHub(),
            detectEnterpriseServiceBus(),
            detectAwsMsk(),
            detectApacheKafka(),
            detectRedpandaKafka(),
            detectAmazonMq()
        ).stream()
         .filter(broker -> broker.isEnabled())
         .collect(Collectors.toList());
    }

    private MultiBrokerConfiguration.BrokerConfig detectConfluentKafka() {
        MultiBrokerConfiguration.BrokerConfig broker = createBrokerTemplate("confluent-kafka",
            org.kafka.resiliency.multibroker.BrokerPlatform.CONFLUENT_KAFKA, 1);

        String bootstrapServers = environment.getProperty("kcr.multi-broker.confluent.bootstrap-servers");
        String apiKey = environment.getProperty("kcr.multi-broker.confluent.api-key");
        String apiSecret = environment.getProperty("kcr.multi-broker.confluent.api-secret");

        // Alternative: Check environment variables
        if (bootstrapServers == null) bootstrapServers = environment.getProperty("CONFLUENT_BOOTSTRAP_SERVERS");
        if (apiKey == null) apiKey = environment.getProperty("CONFLUENT_API_KEY");
        if (apiSecret == null) apiSecret = environment.getProperty("CONFLUENT_API_SECRET");

        if (isValidConfiguration(bootstrapServers, apiKey, apiSecret)) {
            broker.setBootstrapServers(bootstrapServers);
            broker.getSecurity().setUsername(apiKey);
            broker.getSecurity().setPassword(apiSecret);
            broker.getSecurity().setProtocol("SASL_SSL");
            broker.getSecurity().setMechanism("PLAIN");
            broker.setEnabled(true);

            logger.info("🔍 Detected Confluent Kafka configuration");
        } else {
            logger.debug("📋 Confluent Kafka: Configuration template available, not enabled (missing credentials)");
        }

        return broker;
    }

    private MultiBrokerConfiguration.BrokerConfig detectAzureEventHub() {
        MultiBrokerConfiguration.BrokerConfig broker = createBrokerTemplate("azure-eventhub",
            org.kafka.resiliency.multibroker.BrokerPlatform.AZURE_EVENT_HUB, 2);

        String connectionString = environment.getProperty("kcr.multi-broker.azure.connection-string");
        String namespace = environment.getProperty("kcr.multi-broker.azure.namespace");

        // Alternative: Check environment variables
        if (connectionString == null) connectionString = environment.getProperty("AZURE_EVENTHUB_CONNECTION_STRING");
        if (namespace == null) namespace = environment.getProperty("AZURE_EVENTHUB_NAMESPACE");

        if (isValidConfiguration(connectionString) || isValidConfiguration(namespace)) {
            if (namespace != null) {
                broker.setBootstrapServers(namespace + ".servicebus.windows.net:9093");
            }
            if (connectionString != null) {
                broker.getSecurity().setConnectionString(connectionString);
            }
            broker.getSecurity().setProtocol("SASL_SSL");
            broker.getSecurity().setMechanism("PLAIN");
            broker.setEnabled(true);

            logger.info("🔍 Detected Azure Event Hub configuration");
        } else {
            logger.debug("📋 Azure Event Hub: Configuration template available, not enabled (missing connection string)");
        }

        return broker;
    }

    private MultiBrokerConfiguration.BrokerConfig detectEnterpriseServiceBus() {
        MultiBrokerConfiguration.BrokerConfig broker = createBrokerTemplate("enterprise-servicebus",
            org.kafka.resiliency.multibroker.BrokerPlatform.ENTERPRISE_SERVICE_BUS, 3);

        String bootstrapServers = environment.getProperty("kcr.multi-broker.enterprise.bootstrap-servers");
        String keystore = environment.getProperty("kcr.multi-broker.enterprise.keystore");
        String truststore = environment.getProperty("kcr.multi-broker.enterprise.truststore");

        // Alternative: Check environment variables
        if (bootstrapServers == null) bootstrapServers = environment.getProperty("ENTERPRISE_KAFKA_SERVERS");
        if (keystore == null) keystore = environment.getProperty("ENTERPRISE_KEYSTORE_PATH");
        if (truststore == null) truststore = environment.getProperty("ENTERPRISE_TRUSTSTORE_PATH");

        if (isValidConfiguration(bootstrapServers)) {
            broker.setBootstrapServers(bootstrapServers);
            if (keystore != null) {
                broker.getSecurity().setKeystore(keystore);
                broker.getSecurity().setKeystorePassword(environment.getProperty("ENTERPRISE_KEYSTORE_PASSWORD"));
            }
            if (truststore != null) {
                broker.getSecurity().setTruststore(truststore);
                broker.getSecurity().setTruststorePassword(environment.getProperty("ENTERPRISE_TRUSTSTORE_PASSWORD"));
            }
            broker.getSecurity().setProtocol("SSL");
            broker.setEnabled(true);

            logger.info("🔍 Detected Enterprise Service Bus configuration");
        } else {
            logger.debug("📋 Enterprise Service Bus: Configuration template available, not enabled (missing servers)");
        }

        return broker;
    }

    private MultiBrokerConfiguration.BrokerConfig detectAwsMsk() {
        MultiBrokerConfiguration.BrokerConfig broker = createBrokerTemplate("aws-msk",
            org.kafka.resiliency.multibroker.BrokerPlatform.AWS_MSK, 4);

        String bootstrapServers = environment.getProperty("kcr.multi-broker.aws-msk.bootstrap-servers");
        String region = environment.getProperty("kcr.multi-broker.aws-msk.region");

        // Alternative: Check environment variables
        if (bootstrapServers == null) bootstrapServers = environment.getProperty("AWS_MSK_BOOTSTRAP_SERVERS");
        if (region == null) region = environment.getProperty("AWS_REGION");

        if (isValidConfiguration(bootstrapServers)) {
            broker.setBootstrapServers(bootstrapServers);
            broker.getSecurity().setProtocol("SASL_SSL");
            broker.getSecurity().setMechanism("AWS_MSK_IAM");
            broker.setEnabled(true);

            logger.info("🔍 Detected AWS MSK configuration");
        } else {
            logger.debug("📋 AWS MSK: Configuration template available, not enabled (missing bootstrap servers)");
        }

        return broker;
    }

    private MultiBrokerConfiguration.BrokerConfig detectApacheKafka() {
        MultiBrokerConfiguration.BrokerConfig broker = createBrokerTemplate("apache-kafka",
            org.kafka.resiliency.multibroker.BrokerPlatform.APACHE_KAFKA, 5);

        String bootstrapServers = environment.getProperty("kcr.kafka.consumer.bootstrap-servers");

        // Check if it's not default localhost (indicates real configuration)
        if (isValidConfiguration(bootstrapServers) && !bootstrapServers.contains("localhost:9092")) {
            broker.setBootstrapServers(bootstrapServers);
            broker.getSecurity().setProtocol("PLAINTEXT");
            broker.setEnabled(true);

            logger.info("🔍 Detected Apache Kafka configuration");
        } else if (isValidConfiguration(bootstrapServers) && bootstrapServers.contains("localhost:9092")) {
            // Enable localhost for development
            broker.setBootstrapServers(bootstrapServers);
            broker.getSecurity().setProtocol("PLAINTEXT");
            broker.setEnabled(true);

            logger.info("🔍 Detected Apache Kafka (localhost) configuration");
        } else {
            logger.debug("📋 Apache Kafka: Configuration template available, not enabled (using default/missing)");
        }

        return broker;
    }

    private MultiBrokerConfiguration.BrokerConfig detectRedpandaKafka() {
        MultiBrokerConfiguration.BrokerConfig broker = createBrokerTemplate("redpanda-kafka",
            org.kafka.resiliency.multibroker.BrokerPlatform.APACHE_KAFKA, 6); // Redpanda is Kafka-compatible

        String bootstrapServers = environment.getProperty("kcr.multi-broker.redpanda.bootstrap-servers");
        String username = environment.getProperty("kcr.multi-broker.redpanda.username");
        String password = environment.getProperty("kcr.multi-broker.redpanda.password");

        if (isValidConfiguration(bootstrapServers)) {
            broker.setBootstrapServers(bootstrapServers);
            if (username != null && password != null) {
                broker.getSecurity().setProtocol("SASL_SSL");
                broker.getSecurity().setMechanism("SCRAM-SHA-256");
                broker.getSecurity().setUsername(username);
                broker.getSecurity().setPassword(password);
            }
            broker.setEnabled(true);

            logger.info("🔍 Detected Redpanda Kafka configuration");
        } else {
            logger.debug("📋 Redpanda Kafka: Configuration template available, not enabled");
        }

        return broker;
    }

    private MultiBrokerConfiguration.BrokerConfig detectAmazonMq() {
        MultiBrokerConfiguration.BrokerConfig broker = createBrokerTemplate("amazon-mq",
            org.kafka.resiliency.multibroker.BrokerPlatform.APACHE_KAFKA, 7); // Amazon MQ is Kafka-compatible

        String bootstrapServers = environment.getProperty("kcr.multi-broker.amazon-mq.bootstrap-servers");
        String username = environment.getProperty("kcr.multi-broker.amazon-mq.username");
        String password = environment.getProperty("kcr.multi-broker.amazon-mq.password");

        if (isValidConfiguration(bootstrapServers, username, password)) {
            broker.setBootstrapServers(bootstrapServers);
            broker.getSecurity().setProtocol("SASL_SSL");
            broker.getSecurity().setMechanism("PLAIN");
            broker.getSecurity().setUsername(username);
            broker.getSecurity().setPassword(password);
            broker.setEnabled(true);

            logger.info("🔍 Detected Amazon MQ configuration");
        } else {
            logger.debug("📋 Amazon MQ: Configuration template available, not enabled");
        }

        return broker;
    }

    private MultiBrokerConfiguration.BrokerConfig createBrokerTemplate(String name,
            org.kafka.resiliency.multibroker.BrokerPlatform platform, int priority) {
        MultiBrokerConfiguration.BrokerConfig broker = new MultiBrokerConfiguration.BrokerConfig();
        broker.setName(name);
        broker.setPlatform(platform);
        broker.setPriority(priority);
        broker.setEnabled(false); // Default to disabled, will be enabled if properly configured
        return broker;
    }

    private boolean isValidConfiguration(String... values) {
        for (String value : values) {
            if (value == null || value.trim().isEmpty() ||
                value.startsWith("${") || // Placeholder not resolved
                value.equals("your-api-key") || value.equals("your-api-secret") || // Template values
                value.equals("your-namespace") || value.contains("your-")) {
                return false;
            }
        }
        return values.length > 0;
    }
}
