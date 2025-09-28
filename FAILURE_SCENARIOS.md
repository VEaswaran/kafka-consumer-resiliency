# Failure Scenarios and Recovery Testing Guide

This document outlines comprehensive failure scenarios, recovery strategies, and testing approaches for the Kafka Consumer Resiliency (KCR) library. Use this guide to understand how the library handles various failure modes and to validate your implementations.

## Table of Contents

- [Infrastructure Failures](#infrastructure-failures)
- [Application Failures](#application-failures)
- [Network Failures](#network-failures)
- [Resource Exhaustion](#resource-exhaustion)
- [Data Corruption and Poison Pills](#data-corruption-and-poison-pills)
- [Configuration Failures](#configuration-failures)
- [Security Failures](#security-failures)
- [Performance Degradation](#performance-degradation)
- [Testing Strategies](#testing-strategies)
- [Monitoring and Alerting](#monitoring-and-alerting)

## Infrastructure Failures

### 1. Kafka Broker Failure

#### Scenario
Single or multiple Kafka brokers become unavailable due to hardware failure, network partition, or maintenance.

#### KCR Response
- Circuit breaker opens after configurable failure threshold
- Auto-scaling reduces threads to prevent resource waste
- Automatic reconnection attempts with exponential backoff
- Graceful degradation with processing pause

#### Configuration
```yaml
kafka:
  resiliency:
    circuit-breaker:
      failure-threshold: 50
      timeout: 30s
      minimum-calls: 10
    retry:
      max-attempts: 5
      initial-delay: 1s
      max-delay: 60s
    consumer:
      session-timeout: 30s
      heartbeat-interval: 3s
```

#### Testing
```java
@Test
public void testBrokerFailureRecovery() {
    // Start consumer
    consumer.start();
    
    // Simulate broker failure
    kafkaTestContainer.stop();
    
    // Verify circuit breaker opens
    await().until(() -> circuitBreakerManager.getState() == OPEN);
    
    // Restart broker
    kafkaTestContainer.start();
    
    // Verify automatic recovery
    await().until(() -> circuitBreakerManager.getState() == CLOSED);
    await().until(() -> consumer.isHealthy());
}
```

### 2. Zookeeper Failure

#### Scenario
Zookeeper cluster becomes unavailable, affecting Kafka coordination.

#### KCR Response
- Consumer rebalancing failures handled gracefully
- Metadata refresh errors trigger circuit breaker
- Consumer group coordination retries
- Fallback to last known partition assignments

#### Recovery Actions
- Monitor Zookeeper health through KCR metrics
- Implement Zookeeper cluster redundancy
- Use Kafka's built-in resilience mechanisms

### 3. Database Failure

#### Scenario
Primary database becomes unavailable during message processing.

#### KCR Response
- Database connection errors classified as retryable
- Messages sent to retry topic for later processing
- Circuit breaker prevents overwhelming failed database
- Dead letter queue for permanent failures

#### Implementation
```java
@Component
public class OrderProcessor implements ResilientMessageProcessor<String, OrderEvent> {
    
    @Override
    public void process(ConsumerRecord<String, OrderEvent> record, ProcessingContext context) throws Exception {
        try {
            // Process order with database
            orderService.saveOrder(record.value());
            
        } catch (DataAccessException e) {
            // Database connectivity issue - retryable
            log.warn("Database unavailable, will retry: {}", e.getMessage());
            throw new RetryableException("Database connectivity issue", e);
            
        } catch (ConstraintViolationException e) {
            // Data integrity issue - non-retryable
            log.error("Data constraint violation: {}", e.getMessage());
            throw new NonRetryableException("Invalid data", e);
        }
    }
}
```

## Application Failures

### 4. Memory Exhaustion (OutOfMemoryError)

#### Scenario
Application runs out of heap memory due to processing load or memory leaks.

#### KCR Response
- Automatic thread reduction via auto-scaler
- Processing queue size limits prevent memory overflow
- Graceful shutdown with message preservation
- JVM restart triggers with preserved consumer state

#### Prevention Configuration
```yaml
kafka:
  resiliency:
    consumer:
      max-poll-records: 100
      concurrency: 5
    auto-scaling:
      enabled: true
      max-threads: 20
      target-cpu-utilization: 70
    memory-management:
      max-queue-size: 1000
      gc-pressure-threshold: 80
```

#### Monitoring
```java
@Component
public class MemoryMonitor {
    
    @Scheduled(fixedDelay = 30000)
    public void monitorMemory() {
        MemoryMXBean memoryBean = ManagementFactory.getMemoryMXBean();
        MemoryUsage heapUsage = memoryBean.getHeapMemoryUsage();
        
        double memoryUtilization = (double) heapUsage.getUsed() / heapUsage.getMax() * 100;
        
        if (memoryUtilization > 85) {
            log.warn("High memory utilization: {}%", memoryUtilization);
            // Trigger scaling down or alert
        }
    }
}
```

### 5. Processing Thread Deadlock

#### Scenario
Processing threads become deadlocked due to resource contention or circular dependencies.

#### KCR Response
- Thread pool monitoring detects stuck threads
- Automatic thread replacement after timeout
- Circuit breaker activation for consistent failures
- Deadlock detection and recovery mechanisms

#### Detection and Recovery
```java
@Component
public class DeadlockDetector {
    
    private final ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
    
    @Scheduled(fixedDelay = 60000)
    public void detectDeadlocks() {
        long[] deadlockedThreads = threadBean.findDeadlockedThreads();
        
        if (deadlockedThreads != null && deadlockedThreads.length > 0) {
            log.error("Detected {} deadlocked threads", deadlockedThreads.length);
            
            // Trigger thread pool restart
            consumerFactory.restartConsumers();
            
            // Alert monitoring system
            alertService.sendDeadlockAlert(deadlockedThreads);
        }
    }
}
```

### 6. Application Crash/Restart

#### Scenario
Application process crashes or is restarted unexpectedly.

#### KCR Response
- Graceful shutdown preserves message offsets
- Uncommitted messages are reprocessed after restart
- Auto-start functionality resumes consumption
- Consumer group rebalancing handles instance changes

#### Graceful Shutdown Configuration
```java
@PreDestroy
public void gracefulShutdown() {
    log.info("Initiating graceful shutdown...");
    
    // Stop accepting new messages
    consumerFactory.pauseAllConsumers();
    
    // Wait for current processing to complete
    boolean completed = consumerFactory.awaitTermination(30, TimeUnit.SECONDS);
    
    if (!completed) {
        log.warn("Forced shutdown - some messages may be reprocessed");
        consumerFactory.forceShutdown();
    }
    
    log.info("Graceful shutdown completed");
}
```

## Network Failures

### 7. Network Partition

#### Scenario
Network connectivity between consumer and Kafka cluster is lost or degraded.

#### KCR Response
- Connection timeout detection and retry
- Circuit breaker prevents connection attempts during outage
- Local message queue for temporary buffering
- Automatic reconnection when network recovers

#### Network Resilience Configuration
```yaml
kafka:
  resiliency:
    consumer:
      connections-max-idle: 540000
      reconnect-backoff: 50ms
      reconnect-backoff-max: 1000ms
      retry-backoff: 100ms
    circuit-breaker:
      slow-call-threshold: 5s
      timeout: 60s
```

### 8. DNS Resolution Failure

#### Scenario
DNS resolution for Kafka broker addresses fails intermittently.

#### KCR Response
- IP address caching for broker connections
- Fallback to secondary DNS servers
- Bootstrap server list rotation
- Connection pooling with health checks

#### Implementation
```java
@Configuration
public class NetworkResilienceConfig {
    
    @Bean
    public KafkaConsumerFactory kafkaConsumerFactory() {
        Properties props = new Properties();
        
        // Use IP addresses as fallback
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, 
                  "kafka1.example.com:9092,192.168.1.10:9092");
        
        // Connection timeouts
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000");
        
        return new DefaultKafkaConsumerFactory<>(props);
    }
}
```

## Resource Exhaustion

### 9. CPU Saturation

#### Scenario
High CPU utilization degrades processing performance and responsiveness.

#### KCR Response
- Auto-scaler reduces thread count when CPU exceeds threshold
- Processing rate throttling to prevent CPU overload
- Priority-based message processing for critical messages
- Load shedding for non-essential processing

#### CPU Management Configuration
```yaml
kafka:
  resiliency:
    auto-scaling:
      enabled: true
      target-cpu-utilization: 70
      scale-down-threshold: 30
      cpu-monitoring-interval: 30s
    throttling:
      enabled: true
      max-processing-rate: 1000
      cpu-threshold: 85
```

### 10. Disk Space Exhaustion

#### Scenario
Available disk space becomes critically low, affecting logging and temporary storage.

#### KCR Response
- Log rotation and compression to free space
- Temporary file cleanup for processing artifacts
- Alert generation for low disk space conditions
- Graceful degradation with reduced logging

#### Disk Management
```java
@Component
public class DiskSpaceMonitor {
    
    @Value("${logging.file.path:/app/logs}")
    private String logPath;
    
    @Scheduled(fixedDelay = 300000) // 5 minutes
    public void monitorDiskSpace() {
        File logDir = new File(logPath);
        long freeSpace = logDir.getFreeSpace();
        long totalSpace = logDir.getTotalSpace();
        
        double freePercentage = (double) freeSpace / totalSpace * 100;
        
        if (freePercentage < 10) {
            log.error("Critical disk space: {}% remaining", freePercentage);
            
            // Cleanup old log files
            cleanupOldLogs();
            
            // Alert monitoring system
            alertService.sendDiskSpaceAlert(freePercentage);
        }
    }
    
    private void cleanupOldLogs() {
        // Implementation to clean up old log files
    }
}
```

## Data Corruption and Poison Pills

### 11. Malformed Message Data

#### Scenario
Messages contain invalid JSON, corrupted data, or unexpected formats.

#### KCR Response
- Deserialization errors caught and classified as non-retryable
- Poison pill detection and isolation
- Dead letter queue routing for invalid messages
- Message validation and sanitization

#### Poison Pill Handling
```java
@Component
public class RobustMessageProcessor implements ResilientMessageProcessor<String, String> {
    
    private final ObjectMapper objectMapper;
    private final MessageValidator messageValidator;
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        try {
            // Validate message format
            if (!messageValidator.isValid(record.value())) {
                log.error("Invalid message format: topic={}, offset={}, value={}", 
                         record.topic(), record.offset(), record.value());
                throw new NonRetryableException("Invalid message format");
            }
            
            // Parse message
            OrderEvent order = objectMapper.readValue(record.value(), OrderEvent.class);
            
            // Process valid message
            processOrder(order);
            
        } catch (JsonProcessingException e) {
            // JSON parsing error - poison pill
            log.error("JSON parsing error - sending to DLQ: {}", e.getMessage());
            throw new NonRetryableException("Malformed JSON", e);
            
        } catch (ValidationException e) {
            // Business validation error - poison pill
            log.error("Business validation error - sending to DLQ: {}", e.getMessage());
            throw new NonRetryableException("Invalid business data", e);
        }
    }
}
```

### 12. Schema Evolution Issues

#### Scenario
Message schema changes break existing message processing logic.

#### KCR Response
- Schema registry integration for version management
- Backward compatibility validation
- Graceful handling of unknown fields
- Version-specific processing logic

#### Schema Evolution Handling
```java
@Component
public class SchemaAwareProcessor implements ResilientMessageProcessor<String, String> {
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        try {
            // Extract schema version from headers or message
            String schemaVersion = getSchemaVersion(record);
            
            // Process based on schema version
            switch (schemaVersion) {
                case "1.0":
                    processV1Message(record.value());
                    break;
                case "2.0":
                    processV2Message(record.value());
                    break;
                default:
                    // Handle unknown schema versions
                    log.warn("Unknown schema version: {}", schemaVersion);
                    processGenericMessage(record.value());
            }
            
        } catch (UnsupportedSchemaException e) {
            log.error("Unsupported schema version - sending to DLQ: {}", e.getMessage());
            throw new NonRetryableException("Unsupported schema", e);
        }
    }
    
    private String getSchemaVersion(ConsumerRecord<String, String> record) {
        // Extract version from message headers or content
        return record.headers().lastHeader("schema.version") != null ?
               new String(record.headers().lastHeader("schema.version").value()) : "1.0";
    }
}
```

## Configuration Failures

### 13. Invalid Configuration Values

#### Scenario
Configuration contains invalid values causing startup or runtime failures.

#### KCR Response
- Configuration validation at startup
- Fallback to default values for non-critical settings
- Detailed error messages for configuration issues
- Runtime configuration change validation

#### Configuration Validation
```java
@Configuration
@Validated
public class KafkaResiliencyConfig {
    
    @Bean
    @ConfigurationProperties("kafka.resiliency")
    public KafkaResiliencyProperties kafkaResiliencyProperties() {
        return new KafkaResiliencyProperties();
    }
    
    @EventListener
    public void validateConfiguration(ContextRefreshedEvent event) {
        KafkaResiliencyProperties props = kafkaResiliencyProperties();
        
        // Validate configuration values
        if (props.getConsumer().getConcurrency() < 1) {
            throw new IllegalArgumentException("Consumer concurrency must be >= 1");
        }
        
        if (props.getRetry().getMaxAttempts() < 0) {
            throw new IllegalArgumentException("Retry max attempts must be >= 0");
        }
        
        // Additional validation logic...
    }
}
```

### 14. Security Configuration Failures

#### Scenario
SSL certificates, authentication credentials, or security protocols are misconfigured.

#### KCR Response
- Security validation during consumer initialization
- Clear error messages for authentication failures
- Fallback to less secure protocols if configured
- Security audit logging

#### Security Configuration Validation
```java
@Component
public class SecurityConfigValidator {
    
    @EventListener
    public void validateSecurity(ApplicationReadyEvent event) {
        KafkaResiliencyProperties props = kafkaResiliencyProperties();
        
        if ("SSL".equals(props.getConsumer().getSecurityProtocol())) {
            validateSSLConfiguration(props);
        }
        
        if ("SASL_SSL".equals(props.getConsumer().getSecurityProtocol())) {
            validateSASLConfiguration(props);
        }
    }
    
    private void validateSSLConfiguration(KafkaResiliencyProperties props) {
        // Validate SSL keystore and truststore
        String keystorePath = props.getSsl().getKeystoreLocation();
        if (!Files.exists(Paths.get(keystorePath))) {
            throw new IllegalArgumentException("SSL keystore not found: " + keystorePath);
        }
    }
}
```

## Testing Strategies

### Chaos Engineering Tests

#### Infrastructure Chaos Tests
```java
@SpringBootTest
@Testcontainers
public class ChaosEngineeringTest {
    
    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:latest"));
    
    @Test
    public void testRandomBrokerFailures() {
        // Start consumer
        consumer.start();
        
        // Chaos monkey: randomly kill and restart broker
        ScheduledExecutorService chaosMonkey = Executors.newScheduledThreadPool(1);
        chaosMonkey.scheduleAtFixedRate(() -> {
            if (Math.random() < 0.3) { // 30% chance
                kafka.stop();
                try { Thread.sleep(5000); } catch (InterruptedException e) {}
                kafka.start();
            }
        }, 10, 10, TimeUnit.SECONDS);
        
        // Run for 5 minutes and verify resilience
        await().timeout(Duration.ofMinutes(5))
               .until(() -> consumer.getProcessingStats().getSuccessRate() > 0.95);
        
        chaosMonkey.shutdown();
    }
    
    @Test
    public void testNetworkPartition() {
        // Use Toxiproxy to simulate network issues
        ToxiproxyContainer toxiproxy = new ToxiproxyContainer("ghcr.io/shopify/toxiproxy:2.1.4");
        
        // Create proxy for Kafka
        ToxiproxyContainer.ContainerProxy kafkaProxy = toxiproxy.getProxy(kafka, 9092);
        
        // Simulate network latency and packet loss
        kafkaProxy.toxics()
                  .latency("latency", ToxicDirection.DOWNSTREAM, 1000)
                  .setJitter(500);
        
        kafkaProxy.toxics()
                  .limitData("packet-loss", ToxicDirection.DOWNSTREAM, 0)
                  .setBytes(1000);
        
        // Verify consumer handles network issues gracefully
        await().until(() -> circuitBreakerManager.getState() == OPEN);
        
        // Remove network toxics
        kafkaProxy.toxics().get("latency").remove();
        kafkaProxy.toxics().get("packet-loss").remove();
        
        // Verify recovery
        await().until(() -> circuitBreakerManager.getState() == CLOSED);
    }
}
```

### Load Testing
```java
@Test
public void testHighVolumeProcessing() {
    // Configure for high throughput
    KafkaResiliencyProperties props = new KafkaResiliencyProperties();
    props.getConsumer().setConcurrency(50);
    props.getAutoScaling().setMaxThreads(100);
    
    // Send high volume of messages
    for (int i = 0; i < 100000; i++) {
        kafkaTemplate.send("test-topic", "key-" + i, "message-" + i);
    }
    
    // Monitor processing metrics
    await().timeout(Duration.ofMinutes(10))
           .until(() -> consumer.getProcessingStats().getProcessedCount() >= 100000);
    
    // Verify performance metrics
    ProcessingStats stats = consumer.getProcessingStats();
    assertThat(stats.getAverageProcessingTime()).isLessThan(Duration.ofMillis(100));
    assertThat(stats.getSuccessRate()).isGreaterThan(0.99);
}
```

### Failure Injection Tests
```java
@Test
public void testDatabaseFailureRecovery() {
    // Start with healthy database
    consumer.start();
    
    // Inject database failure
    databaseContainer.stop();
    
    // Send messages during failure
    for (int i = 0; i < 100; i++) {
        kafkaTemplate.send("test-topic", "message-" + i);
    }
    
    // Verify messages go to retry topic
    await().until(() -> retryTopicMessageCount() > 0);
    
    // Restore database
    databaseContainer.start();
    
    // Verify retry processing
    await().timeout(Duration.ofMinutes(2))
           .until(() -> retryTopicMessageCount() == 0);
}
```

## Monitoring and Alerting

### Key Metrics to Monitor

#### Consumer Health Metrics
```yaml
# Prometheus alerting rules
groups:
- name: kafka-consumer-resiliency
  rules:
  - alert: ConsumerLagHigh
    expr: kafka_consumer_lag_sum > 1000
    for: 5m
    annotations:
      summary: "High consumer lag detected"
      description: "Consumer lag is {{ $value }} messages"
      
  - alert: CircuitBreakerOpen
    expr: kafka_consumer_circuit_breaker_state == 1
    for: 2m
    annotations:
      summary: "Circuit breaker is open"
      description: "Circuit breaker for {{ $labels.topic }} has been open for 2+ minutes"
      
  - alert: HighRetryRate
    expr: rate(kafka_consumer_retry_attempts_total[5m]) > 10
    for: 3m
    annotations:
      summary: "High retry rate detected"
      description: "Retry rate is {{ $value }} attempts/sec"
      
  - alert: ProcessingErrorRate
    expr: rate(kafka_consumer_messages_failed_total[5m]) / rate(kafka_consumer_messages_processed_total[5m]) > 0.05
    for: 5m
    annotations:
      summary: "High error rate detected"
      description: "Error rate is {{ $value }}%"
```

#### Application Health Dashboard
```json
{
  "dashboard": {
    "title": "KCR Failure Scenarios Dashboard",
    "panels": [
      {
        "title": "Consumer Health Status",
        "type": "stat",
        "targets": [
          {
            "expr": "kafka_consumer_health_status",
            "legendFormat": "{{instance}} - {{topic}}"
          }
        ]
      },
      {
        "title": "Failure Rate by Type",
        "type": "graph",
        "targets": [
          {
            "expr": "rate(kafka_consumer_failures_total[5m]) by (failure_type)",
            "legendFormat": "{{failure_type}}"
          }
        ]
      },
      {
        "title": "Recovery Time",
        "type": "graph",
        "targets": [
          {
            "expr": "kafka_consumer_recovery_time_seconds",
            "legendFormat": "{{recovery_type}}"
          }
        ]
      }
    ]
  }
}
```

### Incident Response Procedures

#### 1. High Consumer Lag Response
```bash
# Check consumer status
curl -s http://service:8080/actuator/kafkaresiliency/stats | jq '.consumerLag'

# Scale up consumers if needed
kubectl scale deployment order-service --replicas=5

# Check for processing bottlenecks
kubectl logs -f deployment/order-service | grep "SLOW_PROCESSING"
```

#### 2. Circuit Breaker Open Response
```bash
# Check circuit breaker status
curl -s http://service:8080/actuator/health/kafka | jq '.details.circuitBreaker'

# Check external dependencies
curl -s http://database:8080/health
curl -s http://payment-service:8080/health

# Force circuit breaker reset (if safe)
curl -X POST http://service:8080/actuator/kafkaresiliency/circuit-breaker/reset
```

This comprehensive failure scenarios guide provides detailed documentation of various failure modes, their detection, response mechanisms, and recovery strategies. It serves as both a reference for understanding the KCR library's resilience capabilities and a practical guide for implementing robust Kafka consumer applications.

The updated documentation now includes:

1. **Comprehensive Failure Coverage**: Infrastructure, application, network, resource, data corruption, configuration, and security failures
2. **Detailed Recovery Strategies**: Specific configurations and code examples for handling each failure type
3. **Testing Approaches**: Chaos engineering, load testing, and failure injection strategies
4. **Monitoring and Alerting**: Prometheus rules, Grafana dashboards, and incident response procedures
5. **Microservice Integration**: Complete examples showing how to integrate KCR into Spring Boot microservices with Docker, Kubernetes, and cloud platform support

The documentation is now enterprise-ready and provides everything needed to successfully integrate and operate the KCR library in production microservice environments.
