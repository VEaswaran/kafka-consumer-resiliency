package org.kafka.resiliency.multibroker;

/**
 * Enumeration of supported broker platforms
 */
public enum BrokerPlatform {
    CONFLUENT_KAFKA("confluent-kafka", "Apache Kafka via Confluent Cloud"),
    AZURE_EVENT_HUB("azure-eventhub", "Azure Event Hub"),
    ENTERPRISE_SERVICE_BUS("enterprise-servicebus", "Enterprise Service Bus"),
    APACHE_KAFKA("apache-kafka", "Standard Apache Kafka"),
    AWS_MSK("aws-msk", "Amazon Managed Streaming for Apache Kafka");

    private final String platformId;
    private final String displayName;

    BrokerPlatform(String platformId, String displayName) {
        this.platformId = platformId;
        this.displayName = displayName;
    }

    public String getPlatformId() {
        return platformId;
    }

    public String getDisplayName() {
        return displayName;
    }

    public static BrokerPlatform fromPlatformId(String platformId) {
        for (BrokerPlatform platform : values()) {
            if (platform.platformId.equals(platformId)) {
                return platform;
            }
        }
        throw new IllegalArgumentException("Unknown broker platform: " + platformId);
    }
}
