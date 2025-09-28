package org.kafka.resiliency.config;

import org.kafka.resiliency.multibroker.MultiBrokerConfiguration;
import org.kafka.resiliency.multibroker.MultiBrokerConnectionManager;

import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Auto-configuration for multi-broker support with smart detection
 * Components are only created when brokers are properly configured and detected
 */
@Configuration
public class MultiBrokerAutoConfiguration {

    /**
     * Create MultiBrokerConnectionManager only when multi-broker configuration is detected and enabled
     */
    @Bean
    @ConditionalOnBean(MultiBrokerConfiguration.class)
    @ConditionalOnProperty(name = "kcr.multi-broker.enabled", havingValue = "true", matchIfMissing = false)
    public MultiBrokerConnectionManager multiBrokerConnectionManager(
            MultiBrokerConfiguration config,
            KafkaMetricsCollector metricsCollector) {
        return new MultiBrokerConnectionManager(config, metricsCollector);
    }



}
