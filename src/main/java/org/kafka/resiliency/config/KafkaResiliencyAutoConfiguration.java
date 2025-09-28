package org.kafka.resiliency.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.kafka.resiliency.autoscale.IntelligentAutoScaler;
import org.kafka.resiliency.backpressure.BackpressureManager;
import org.kafka.resiliency.circuit.KafkaCircuitBreakerManager;
import org.kafka.resiliency.core.ResilientKafkaConsumerFactory;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.kafka.resiliency.retry.IntelligentRetryStrategy;
import org.kafka.resiliency.retry.RetryTopicManager;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableScheduling;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.HashMap;
import java.util.Map;

/**
 * Auto-configuration for Kafka Consumer Resiliency Library
 * Follows Spring Boot auto-configuration patterns and Netflix OSS practices
 */
@AutoConfiguration
@ConditionalOnClass({KafkaProducer.class, AdminClient.class})
@ConditionalOnProperty(prefix = "kcr.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(KafkaResiliencyProperties.class)
@EnableKafka
@EnableScheduling
@ComponentScan(basePackages = "org.kafka.resiliency") // Adjusted base package to the actual library root so optional component scanning works if needed
public class KafkaResiliencyAutoConfiguration {

    private final KafkaResiliencyProperties properties;

    public KafkaResiliencyAutoConfiguration(KafkaResiliencyProperties properties) {
        this.properties = properties;
    }

    @Bean
    @ConditionalOnMissingBean
    public MeterRegistry meterRegistry() {
        return new SimpleMeterRegistry();
    }

    @Bean
    @ConditionalOnMissingBean
    public AdminClient kafkaAdminClient() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getConsumer().getBootstrapServers());
        configs.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) properties.getTimeout().getProcessing().toMillis());
        configs.put(AdminClientConfig.CONNECTIONS_MAX_IDLE_MS_CONFIG, (int) properties.getTimeout().getConnection().toMillis());
        configs.put(AdminClientConfig.METADATA_MAX_AGE_CONFIG, (int) properties.getTimeout().getMetadata().toMillis());

        // Production-grade configurations
        configs.put(AdminClientConfig.RETRIES_CONFIG, 3);
        configs.put(AdminClientConfig.RETRY_BACKOFF_MS_CONFIG, 1000);
        configs.put(AdminClientConfig.RECONNECT_BACKOFF_MS_CONFIG, 1000);
        configs.put(AdminClientConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, 10000);

        return AdminClient.create(configs);
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaProducer<Object, Object> retryKafkaProducer() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getConsumer().getBootstrapServers());
        // Use StringSerializer for Object types - Spring will handle object serialization
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        // Production-grade producer configurations following Netflix and AWS patterns
        configs.put(ProducerConfig.ACKS_CONFIG, "all"); // Wait for all replicas
        configs.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        configs.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1); // Ensure ordering
        configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true); // Prevent duplicates
        configs.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) properties.getTimeout().getProcessing().toMillis()+2000);
        configs.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) properties.getTimeout().getProcessing().toMillis());

        // Batching and compression for performance
        configs.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768); // 32KB batches
        configs.put(ProducerConfig.LINGER_MS_CONFIG, 5); // Wait 5ms for batching
        configs.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        configs.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864); // 64MB buffer

        return new KafkaProducer<>(configs);
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaCircuitBreakerManager kafkaCircuitBreakerManager(KafkaMetricsCollector metricsCollector) {
        return new KafkaCircuitBreakerManager(properties, metricsCollector);
    }

    @Bean
    @ConditionalOnMissingBean
    public IntelligentRetryStrategy intelligentRetryStrategy(KafkaMetricsCollector metricsCollector) {
        return new IntelligentRetryStrategy(properties, metricsCollector);
    }

    @Bean
    @ConditionalOnMissingBean
    public RetryTopicManager retryTopicManager(KafkaMetricsCollector metricsCollector,
                                              AdminClient kafkaAdminClient,
                                              KafkaProducer<Object, Object> retryKafkaProducer) {
        return new RetryTopicManager(properties, metricsCollector, kafkaAdminClient, retryKafkaProducer);
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaMetricsCollector kafkaMetricsCollector(MeterRegistry meterRegistry) {
        return new KafkaMetricsCollector(meterRegistry);
    }

    @Bean
    @ConditionalOnMissingBean
    public IntelligentAutoScaler intelligentAutoScaler(KafkaMetricsCollector metricsCollector) {
        return new IntelligentAutoScaler(properties, metricsCollector);
    }

    @Bean
    @ConditionalOnMissingBean
    public BackpressureManager backpressureManager(KafkaMetricsCollector metricsCollector) {
        return new BackpressureManager(properties, metricsCollector);
    }

    @Bean
    @ConditionalOnMissingBean
    public ResilientKafkaConsumerFactory resilientKafkaConsumerFactory(
            KafkaCircuitBreakerManager circuitBreakerManager,
            IntelligentRetryStrategy retryStrategy,
            RetryTopicManager retryTopicManager,
            KafkaMetricsCollector metricsCollector,
            BackpressureManager backpressureManager) {
        return new ResilientKafkaConsumerFactory(properties,
                circuitBreakerManager,
                retryStrategy,
                retryTopicManager,
                metricsCollector,
                backpressureManager);
    }

    /**
     * Default consumer configuration with production-grade settings
     */
    @Bean
    @ConditionalOnMissingBean(name = "resilientConsumerConfigs")
    public Map<String, Object> resilientConsumerConfigs() {
        Map<String, Object> configs = new HashMap<>();

        // Basic configurations
        configs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getConsumer().getBootstrapServers());
        configs.put(ConsumerConfig.GROUP_ID_CONFIG, properties.getConsumer().getGroupId());
        configs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // Resiliency configurations
        configs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, properties.getConsumer().getAutoOffsetReset());
        configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, properties.getConsumer().isEnableAutoCommit());
        configs.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, properties.getConsumer().getMaxPollRecords());
        configs.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) properties.getConsumer().getMaxPollInterval().toMillis());
        configs.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, (int) properties.getConsumer().getSessionTimeout().toMillis());
        configs.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, (int) properties.getConsumer().getHeartbeatInterval().toMillis());

        // Production-grade timeout configurations
        configs.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) properties.getTimeout().getProcessing().toMillis());
        configs.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) properties.getTimeout().getProcessing().toMillis());
        configs.put(ConsumerConfig.CONNECTIONS_MAX_IDLE_MS_CONFIG, (int) properties.getTimeout().getConnection().toMillis());
        configs.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, (int) properties.getTimeout().getMetadata().toMillis());

        // Performance optimizations
        configs.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024); // 1KB minimum fetch
        configs.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500); // Max 500ms wait
        configs.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1048576); // 1MB max per partition

        // Security configurations (can be overridden)
        configs.put("security.protocol", "PLAINTEXT");

        return configs;
    }
}
