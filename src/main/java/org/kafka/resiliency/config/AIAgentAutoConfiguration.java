package org.kafka.resiliency.config;

import org.kafka.resiliency.agent.AIAgentManager;
import org.kafka.resiliency.circuit.KafkaCircuitBreakerManager;
import org.kafka.resiliency.monitoring.KafkaMonitoringService;
import org.kafka.resiliency.multibroker.MultiBrokerConnectionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 🤖 Auto-configuration for AI Agent system
 *
 * This configuration automatically sets up the AI agent framework
 * when enabled via properties.
 */
@Configuration
@ConditionalOnProperty(prefix = "kcr.ai-agent", name = "enabled", havingValue = "true")
@EnableScheduling
public class AIAgentAutoConfiguration {

    private static final Logger logger = LoggerFactory.getLogger(AIAgentAutoConfiguration.class);

    @Bean
    public AIAgentManager aiAgentManager(KafkaMonitoringService monitoringService,
                                        KafkaCircuitBreakerManager circuitBreakerManager,
                                        MultiBrokerConnectionManager multiBrokerManager) {
        logger.info("🚀 Configuring AI Agent Manager");
        return new AIAgentManager(monitoringService, circuitBreakerManager, multiBrokerManager);
    }

    // MonitoringEventTrigger is already registered as @Service, so no @Bean needed here
}
