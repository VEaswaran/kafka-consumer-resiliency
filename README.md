# Kafka Consumer Resiliency (KCR) Library

A world-class, enterprise-grade Kafka consumer library with intelligent auto-scaling, circuit breaking, and retry mechanisms. Implements patterns from AWS SQS, Google Cloud Pub/Sub, and Netflix Hystrix for production-ready message consumption.

## Features

### 🚀 Enterprise-Grade Resiliency
- **AWS-Style Auto-Scaling**: Intelligent thread management based on queue depth, CPU utilization, and consumer lag
- **Netflix Hystrix Circuit Breaking**: Automatic failure detection and recovery with configurable thresholds
- **Google Cloud Pub/Sub Retry Patterns**: Exponential backoff with jitter and dead letter queues

### 🔧 Advanced Processing Capabilities
- **Intelligent Retry Strategy**: Context-aware retry logic with different strategies per exception type
- **Dead Letter Queue Support**: Automatic routing of failed messages after retry exhaustion
- **Async Processing Support**: CompletableFuture-based asynchronous message processing
- **Idempotent Processing**: Built-in support for retry safety and duplicate detection

### 📊 Production Monitoring
- **Comprehensive Metrics**: Integration with Micrometer for detailed observability
- **Health Checks**: Built-in health monitoring for all components
- **Processing Context**: Rich metadata for intelligent processing decisions

### ⚙️ Spring Boot Integration
- **Auto-Configuration**: Zero-configuration setup with sensible defaults
- **Configuration Properties**: Externalized configuration with validation
- **Lifecycle Management**: Automatic startup/shutdown with Spring container

## Quick Start

### 1. Add Dependencies

```xml
<dependency>
    <groupId>org.demo.project</groupId>
    <artifactId>kafka-consumer-resiliency</artifactId>
    <version>1.0.0</version>
</dependency>
```

### 2. Configure Properties

```yaml
kafka:
  resiliency:
    consumer:
      bootstrap-servers: localhost:9092
      group-id: my-consumer-group
      concurrency: 10
      auto-start: true
    circuit-breaker:
      failure-threshold: 50
      timeout: 30s
    retry:
      max-attempts: 3
      initial-delay: 1s
      max-delay: 30s
    dead-letter:
      enabled: true
```

### 3. Create Message Processor

```java
@Component
public class OrderProcessor implements ResilientMessageProcessor<String, String> {
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        // Parse the order
        OrderEvent order = objectMapper.readValue(record.value(), OrderEvent.class);
        
        // Check if this is a retry
        if (context.isRetry()) {
            log.info("Retry attempt {} for order: {}", context.getAttemptNumber(), order.getId());
        }
        
        // Process the order
        orderService.processOrder(order);
        
        log.info("Successfully processed order: {} in {}ms", 
                order.getId(), context.getProcessingAge());
    }
}
```

### 4. Start Consumer

```java
@Service
public class OrderConsumerService {
    
    private final ResilientKafkaConsumerFactory consumerFactory;
    private final OrderProcessor orderProcessor;
    
    @PostConstruct
    public void startConsumer() {
        ResilientKafkaConsumer<String, String> consumer = consumerFactory.createConsumer(
            "orders",           // topic name
            String.class,       // key type
            String.class,       // value type
            orderProcessor      // message processor
        );
        
        consumer.start();
    }
}
```

## Advanced Usage

### Async Processing with CompletableFuture

```java
@Component
public class AsyncNotificationProcessor implements AsyncResilientMessageProcessor<String, String> {
    
    @Override
    public CompletableFuture<Void> processAsync(ConsumerRecord<String, String> record, 
                                               ProcessingContext context) {
        return CompletableFuture.supplyAsync(() -> {
            // Send email notification
            return emailService.sendNotificationAsync(record.value());
        })
        .thenCompose(emailResult -> {
            // Send push notification
            return pushService.sendNotificationAsync(record.value());
        })
        .thenRun(() -> {
            log.info("All notifications sent successfully");
        });
    }
}

// Usage
ResilientKafkaConsumer<String, String> asyncConsumer = consumerFactory.createAsyncConsumer(
    "notifications", String.class, String.class, asyncProcessor
);
```

### Custom Error Handling

```java
@Component
public class PaymentProcessor implements ResilientMessageProcessor<String, String> {
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        try {
            PaymentEvent payment = parsePayment(record.value());
            
            // Idempotency check for retries
            if (context.isRetry() && isPaymentAlreadyProcessed(payment.getId())) {
                log.info("Payment already processed, skipping: {}", payment.getId());
                return; // Successful idempotent completion
            }
            
            processPayment(payment);
            
        } catch (InvalidPaymentException e) {
            // Non-retryable business error - will go to DLQ
            log.error("Invalid payment data: {}", e.getMessage());
            throw e;
            
        } catch (PaymentGatewayTimeoutException e) {
            // Retryable infrastructure error
            log.warn("Payment gateway timeout, will retry: {}", e.getMessage());
            throw e;
            
        } catch (Exception e) {
            // Unknown error - let retry strategy decide
            log.error("Unexpected payment processing error", e);
            throw e;
        }
    }
}
```

### Multiple Topic Consumers

```java
@Service
public class MultiTopicConsumerService {
    
    @PostConstruct
    public void startConsumers() {
        List<String> topics = Arrays.asList("orders", "payments", "shipments");
        
        List<ResilientKafkaConsumer<String, String>> consumers = 
            consumerFactory.createMultipleConsumers(
                topics,
                String.class,
                String.class,
                unifiedProcessor
            );
        
        // Start all consumers
        consumers.forEach(ResilientKafkaConsumer::start);
    }
}
```

## Configuration Reference

### Consumer Configuration

```yaml
kafka:
  resiliency:
    consumer:
      bootstrap-servers: localhost:9092        # Kafka broker addresses
      group-id: my-app                        # Consumer group ID
      concurrency: 10                         # Number of concurrent threads
      auto-start: true                        # Auto-start consumers
      auto-offset-reset: earliest             # Offset reset strategy
      enable-auto-commit: false               # Manual offset management
      max-poll-records: 500                   # Records per poll
      session-timeout: 30s                    # Session timeout
      heartbeat-interval: 3s                  # Heartbeat interval
      max-poll-interval: 5m                   # Max poll interval
```

### Circuit Breaker Configuration

```yaml
kafka:
  resiliency:
    circuit-breaker:
      failure-threshold: 50                   # Failure percentage threshold
      timeout: 30s                           # Circuit open timeout
      minimum-calls: 10                      # Minimum calls before evaluation
      slow-call-threshold: 5s                # Slow call threshold
      slow-call-rate-threshold: 50           # Slow call percentage threshold
```

### Retry Configuration

```yaml
kafka:
  resiliency:
    retry:
      max-attempts: 3                        # Maximum retry attempts
      initial-delay: 1s                      # Initial retry delay
      max-delay: 30s                         # Maximum retry delay
      multiplier: 2.0                        # Backoff multiplier
      jitter: true                           # Add jitter to delays
      retryable-exceptions:                  # Retryable exception patterns
        - ".*TimeoutException"
        - ".*ServiceUnavailableException"
      non-retryable-exceptions:              # Non-retryable exceptions
        - ".*ValidationException"
        - ".*SecurityException"
```

### Auto-Scaling Configuration

```yaml
kafka:
  resiliency:
    auto-scaling:
      enabled: true                          # Enable auto-scaling
      min-threads: 1                         # Minimum thread count
      max-threads: 50                        # Maximum thread count
      target-cpu-utilization: 70            # Target CPU utilization %
      scale-up-threshold: 80                 # Scale up threshold %
      scale-down-threshold: 30               # Scale down threshold %
      scale-up-cooldown: 5m                  # Scale up cooldown period
      scale-down-cooldown: 10m               # Scale down cooldown period
```

### Dead Letter Queue Configuration

```yaml
kafka:
  resiliency:
    dead-letter:
      enabled: true                          # Enable DLQ
      topic-suffix: "-dlq"                   # DLQ topic suffix
      retention-period: 7d                   # Message retention period
```

## Monitoring and Observability

### Metrics

The library provides comprehensive metrics through Micrometer:

- `kafka.consumer.messages.processed` - Total messages processed
- `kafka.consumer.messages.failed` - Total messages failed
- `kafka.consumer.processing.time` - Message processing time
- `kafka.consumer.retry.attempts` - Retry attempt counts
- `kafka.consumer.circuit.breaker.state` - Circuit breaker states
- `kafka.consumer.dead.letter.messages` - Dead letter message counts

### Health Checks

```java
@Component
public class KafkaHealthIndicator {
    
    private final ResilientKafkaConsumerFactory factory;
    
    @EventListener
    public void healthCheck() {
        HealthStatus status = factory.getHealthStatus();
        
        if (!status.isHealthy()) {
            log.error("Kafka consumer factory unhealthy: {}", status.getDetails());
            // Alert monitoring system
        }
    }
}
```

### Processing Statistics

```java
// Get real-time processing statistics
ProcessingStats stats = consumer.getProcessingStats();

log.info("Consumer stats: topic={}, running={}, queueSize={}, cpu={}, lag={}, threads={}",
         stats.getTopicName(),
         stats.isRunning(),
         stats.getQueueSize(),
         stats.getCpuUtilization(),
         stats.getConsumerLag(),
         stats.getCurrentThreads());
```

## Architecture

### Core Components

1. **ResilientKafkaConsumer**: Main consumer with full resiliency stack
2. **IntelligentAutoScaler**: AWS-style auto-scaling based on metrics
3. **KafkaCircuitBreakerManager**: Netflix Hystrix-inspired circuit breaking
4. **IntelligentRetryStrategy**: Context-aware retry with exponential backoff
5. **RetryTopicManager**: Dead letter queue and retry topic management
6. **KafkaMetricsCollector**: Comprehensive metrics collection

### Processing Flow

```
Message → Circuit Breaker → Message Processor → Success/Failure
    ↓                           ↓
Circuit Open               Retry Strategy
    ↓                           ↓
Skip Processing           Retry Topic → DLQ
```

### Auto-Scaling Algorithm

The auto-scaler uses a sophisticated algorithm inspired by AWS Auto Scaling:

1. **Metrics Collection**: CPU utilization, queue depth, consumer lag
2. **Decision Making**: Multi-factor analysis with weighted scoring
3. **Scaling Actions**: Gradual thread adjustment with cooldown periods
4. **Safety Limits**: Min/max thread boundaries with overflow protection

## Best Practices

### 1. Idempotent Processing

Always design your message processors to be idempotent:

```java
@Override
public void process(ConsumerRecord<String, String> record, ProcessingContext context) {
    String messageId = extractMessageId(record);
    
    // Check if already processed (important for retries)
    if (context.isRetry() && isAlreadyProcessed(messageId)) {
        log.info("Message already processed, skipping: {}", messageId);
        return;
    }
    
    // Process message
    processMessage(record);
    
    // Mark as processed
    markAsProcessed(messageId);
}
```

### 2. Exception Classification

Properly classify exceptions for optimal retry behavior:

```java
// Retryable exceptions (infrastructure failures)
- ConnectException
- TimeoutException
- ServiceUnavailableException

// Non-retryable exceptions (business logic errors)
- ValidationException
- SecurityException
- ParseException
```

### 3. Resource Management

Use proper resource management to avoid memory leaks:

```java
@PreDestroy
public void cleanup() {
    if (consumer != null) {
        consumer.shutdown(Duration.ofSeconds(30));
    }
}
```

### 4. Threading Considerations

The library is thread-safe, but consider these guidelines:

```java
// Good: One consumer per topic per service
@Service
public class OrderService {
    private final ResilientKafkaConsumer<String, OrderEvent> orderConsumer;
    
    // Process orders with dedicated consumer
}

// Avoid: Sharing consumers across different business domains
```

### 5. Configuration Tuning

Optimize configuration based on your use case:

```yaml
# High-throughput scenario
kafka:
  resiliency:
    consumer:
      concurrency: 50
      max-poll-records: 1000
    auto-scaling:
      max-threads: 100
      target-cpu-utilization: 80

# Low-latency scenario  
kafka:
  resiliency:
    consumer:
      concurrency: 5
      max-poll-records: 10
    retry:
      max-attempts: 1
```

## Microservice Integration Guide

### Spring Boot Microservice Setup

#### 1. Maven Dependencies

Add these dependencies to your microservice's `pom.xml`:

```xml
<dependencies>
    <!-- KCR Library -->
    <dependency>
        <groupId>org.kafka.resiliency</groupId>
        <artifactId>kafka-consumer-resiliency</artifactId>
        <version>${kcr.version}</version>
    </dependency>
    
    <!-- Spring Boot Starters -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter</artifactId>
    </dependency>
    
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-actuator</artifactId>
    </dependency>
    
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    
    <!-- Monitoring -->
    <dependency>
        <groupId>io.micrometer</groupId>
        <artifactId>micrometer-registry-prometheus</artifactId>
    </dependency>
</dependencies>
```

#### 2. Application Configuration

Configure your microservice with environment-specific settings:

```yaml
# application.yml
spring:
  application:
    name: order-processing-service
  profiles:
    active: ${SPRING_PROFILES_ACTIVE:dev}

server:
  port: 8080

management:
  endpoints:
    web:
      exposure:
        include: health,metrics,prometheus,kafkaresiliency
  endpoint:
    health:
      show-details: always

kafka:
  resiliency:
    consumer:
      bootstrap-servers: ${KAFKA_BROKERS:localhost:9092}
      group-id: ${spring.application.name}
      auto-start: true
      concurrency: ${KAFKA_CONCURRENCY:10}
    circuit-breaker:
      failure-threshold: ${CB_FAILURE_THRESHOLD:50}
      timeout: ${CB_TIMEOUT:30s}
    retry:
      max-attempts: ${RETRY_MAX_ATTEMPTS:3}
      initial-delay: ${RETRY_INITIAL_DELAY:1s}
    monitoring:
      enabled: true
      metrics-export-interval: 30s
```

#### 3. Service Implementation

Create a complete microservice with KCR integration:

```java
@SpringBootApplication
@EnableKafkaResiliency
public class OrderProcessingApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderProcessingApplication.class, args);
    }
}

@Service
@Slf4j
public class OrderProcessingService {
    
    private final OrderRepository orderRepository;
    private final PaymentService paymentService;
    private final InventoryService inventoryService;
    private final NotificationService notificationService;
    
    @ResilientKafkaListener(
        topic = "orders", 
        containerFactory = "resilientKafkaListenerContainerFactory"
    )
    public void processOrder(ConsumerRecord<String, OrderEvent> record, 
                           ProcessingContext context) throws Exception {
        
        OrderEvent orderEvent = record.value();
        String orderId = orderEvent.getOrderId();
        
        log.info("Processing order: {} (attempt: {})", orderId, 
                context.getAttemptNumber());
        
        try {
            // Idempotency check
            if (context.isRetry() && orderRepository.existsByOrderId(orderId)) {
                log.info("Order {} already processed, skipping", orderId);
                return;
            }
            
            // Business logic with distributed transaction pattern
            Order order = processOrderLogic(orderEvent, context);
            
            // Async notifications (fire and forget)
            notificationService.sendOrderConfirmationAsync(order);
            
            log.info("Successfully processed order: {} in {}ms", 
                    orderId, context.getProcessingAge());
                    
        } catch (InsufficientInventoryException e) {
            // Business rule violation - don't retry
            log.warn("Insufficient inventory for order: {}", orderId);
            handleInventoryShortage(orderEvent);
            throw new NonRetryableException("Insufficient inventory", e);
            
        } catch (PaymentDeclinedException e) {
            // Business rule violation - don't retry  
            log.warn("Payment declined for order: {}", orderId);
            handlePaymentDeclined(orderEvent);
            throw new NonRetryableException("Payment declined", e);
            
        } catch (ExternalServiceException e) {
            // Infrastructure issue - retry
            log.error("External service error for order: {}", orderId, e);
            throw e; // Will be retried automatically
        }
    }
    
    private Order processOrderLogic(OrderEvent orderEvent, ProcessingContext context) {
        // Implement your business logic here
        Order order = Order.fromEvent(orderEvent);
        
        // Validate inventory
        inventoryService.reserveItems(order.getItems());
        
        // Process payment
        PaymentResult paymentResult = paymentService.processPayment(
            order.getPaymentInfo(), 
            order.getTotalAmount()
        );
        
        order.setPaymentId(paymentResult.getTransactionId());
        order.setStatus(OrderStatus.CONFIRMED);
        
        return orderRepository.save(order);
    }
}
```

#### 4. Custom Configuration Classes

```java
@Configuration
@EnableConfigurationProperties(KafkaResiliencyProperties.class)
public class KafkaConfiguration {
    
    @Bean
    @Primary
    public ResilientKafkaConsumerFactory resilientKafkaConsumerFactory(
            KafkaResiliencyProperties properties) {
        return new ResilientKafkaConsumerFactory(properties);
    }
    
    @Bean
    public KafkaListenerContainerFactory<?> resilientKafkaListenerContainerFactory(
            ResilientKafkaConsumerFactory consumerFactory) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = 
            new ConcurrentKafkaListenerContainerFactory<>();
        
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(properties.getConsumer().getConcurrency());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        
        return factory;
    }
}
```

### Docker Integration

#### Dockerfile

```dockerfile
FROM openjdk:17-jre-slim

ARG JAR_FILE=target/*.jar
COPY ${JAR_FILE} app.jar

# Add monitoring agent (optional)
COPY --from=prom/node-exporter:latest /bin/node_exporter /usr/local/bin/

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=60s --retries=3 \
  CMD curl -f http://localhost:8080/actuator/health || exit 1

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app.jar"]
```

#### Docker Compose for Local Development

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  redis:
    image: redis:alpine
    ports:
      - "6379:6379"

  order-service:
    build: .
    depends_on:
      - kafka
      - redis
    ports:
      - "8080:8080"
    environment:
      KAFKA_BROKERS: kafka:9092
      REDIS_HOST: redis
      SPRING_PROFILES_ACTIVE: docker
    volumes:
      - ./logs:/app/logs
```

### Kubernetes Deployment

#### Deployment YAML

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: order-processing-service
  labels:
    app: order-processing-service
spec:
  replicas: 3
  selector:
    matchLabels:
      app: order-processing-service
  template:
    metadata:
      labels:
        app: order-processing-service
    spec:
      containers:
      - name: order-processing-service
        image: your-registry/order-processing-service:latest
        ports:
        - containerPort: 8080
        env:
        - name: KAFKA_BROKERS
          value: "kafka-cluster:9092"
        - name: SPRING_PROFILES_ACTIVE
          value: "kubernetes"
        - name: KAFKA_CONCURRENCY
          value: "5"
        resources:
          requests:
            memory: "512Mi"
            cpu: "250m"
          limits:
            memory: "1Gi" 
            cpu: "500m"
        livenessProbe:
          httpGet:
            path: /actuator/health/liveness
            port: 8080
          initialDelaySeconds: 60
          periodSeconds: 30
        readinessProbe:
          httpGet:
            path: /actuator/health/readiness
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: order-processing-service
spec:
  selector:
    app: order-processing-service
  ports:
  - protocol: TCP
    port: 80
    targetPort: 8080
  type: ClusterIP
```

### Monitoring and Observability Integration

#### Prometheus Configuration

```yaml
# prometheus.yml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'order-processing-service'
    static_configs:
      - targets: ['order-processing-service:8080']
    metrics_path: /actuator/prometheus
    scrape_interval: 30s
```

#### Grafana Dashboard

```json
{
  "dashboard": {
    "title": "KCR Order Processing Service",
    "panels": [
      {
        "title": "Message Processing Rate",
        "type": "graph",
        "targets": [
          {
            "expr": "rate(kafka_consumer_messages_processed_total[5m])",
            "legendFormat": "{{topic}} - {{instance}}"
          }
        ]
      },
      {
        "title": "Circuit Breaker State",
        "type": "stat",
        "targets": [
          {
            "expr": "kafka_consumer_circuit_breaker_state",
            "legendFormat": "{{topic}} - {{state}}"
          }
        ]
      },
      {
        "title": "Consumer Lag",
        "type": "graph", 
        "targets": [
          {
            "expr": "kafka_consumer_lag_sum",
            "legendFormat": "{{topic}} - {{partition}}"
          }
        ]
      }
    ]
  }
}
```

## Cloud Platform Integration

### AWS Integration

#### EKS with MSK (Managed Streaming for Kafka)

```yaml
# application-aws.yml
kafka:
  resiliency:
    consumer:
      bootstrap-servers: ${MSK_BOOTSTRAP_SERVERS}
      security-protocol: SSL
    aws:
      msk:
        cluster-arn: ${MSK_CLUSTER_ARN}
        region: ${AWS_REGION}
      cloudwatch:
        enabled: true
        namespace: "KCR/OrderProcessing"
```

### Azure Integration

#### AKS with Event Hubs

```yaml
# application-azure.yml
kafka:
  resiliency:
    consumer:
      bootstrap-servers: ${EVENTHUBS_NAMESPACE}.servicebus.windows.net:9093
      security-protocol: SASL_SSL
      sasl-mechanism: PLAIN
      sasl-jaas-config: |
        org.apache.kafka.common.security.plain.PlainLoginModule required
        username="$ConnectionString"
        password="${EVENTHUBS_CONNECTION_STRING}";
```

### GCP Integration

#### GKE with Pub/Sub Integration

```yaml
# application-gcp.yml
kafka:
  resiliency:
    consumer:
      bootstrap-servers: ${CONFLUENT_CLOUD_BOOTSTRAP_SERVERS}
    gcp:
      pubsub:
        fallback-enabled: true
        project-id: ${GCP_PROJECT_ID}
        subscription: ${PUBSUB_SUBSCRIPTION}
```

## Performance Tuning

### High-Throughput Configuration

For services processing >10k messages/second:

```yaml
kafka:
  resiliency:
    consumer:
      concurrency: 50
      max-poll-records: 1000
      fetch-min-bytes: 1048576  # 1MB
      fetch-max-wait: 500ms
    auto-scaling:
      enabled: true
      max-threads: 100
      target-cpu-utilization: 75
    batch-processing:
      enabled: true
      batch-size: 100
      flush-interval: 1s
```

### Low-Latency Configuration

For services requiring <100ms processing time:

```yaml
kafka:
  resiliency:
    consumer:
      concurrency: 5
      max-poll-records: 1
      fetch-min-bytes: 1
      fetch-max-wait: 10ms
    retry:
      max-attempts: 1
      initial-delay: 10ms
    circuit-breaker:
      slow-call-threshold: 50ms
```

## Troubleshooting

### Common Issues and Solutions

#### 1. High Consumer Lag

**Symptoms**: Messages piling up, increasing processing time
**Solutions**:
```yaml
# Increase concurrency
kafka:
  resiliency:
    consumer:
      concurrency: 20
    auto-scaling:
      enabled: true
      max-threads: 50
```

#### 2. Circuit Breaker Frequently Open

**Symptoms**: Messages being skipped, circuit breaker state = OPEN
**Solutions**:
```java
// Check and improve error handling
@Override
public void process(ConsumerRecord<String, String> record, ProcessingContext context) {
    try {
        // Process message
    } catch (RetryableException e) {
        // Let it retry
        throw e;
    } catch (BusinessException e) {
        // Don't retry business errors
        throw new NonRetryableException(e);
    }
}
```

#### 3. Memory Leaks

**Symptoms**: OutOfMemoryError, increasing heap usage
**Solutions**:
```yaml
# Reduce batch sizes
kafka:
  resiliency:
    consumer:
      max-poll-records: 100
      concurrency: 10
```

#### 4. Slow Processing

**Symptoms**: High processing times, CPU bottlenecks
**Solutions**:
- Enable async processing
- Use batch processing for DB operations
- Optimize business logic
- Check external service timeouts

### Debug Configuration

```yaml
# application-debug.yml
logging:
  level:
    org.kafka.resiliency: DEBUG
    org.apache.kafka: INFO

kafka:
  resiliency:
    monitoring:
      detailed-metrics: true
      slow-query-threshold: 1s
    debug:
      log-processing-context: true
      log-retry-attempts: true
```

### Health Check Endpoints

The library provides several health check endpoints:

- `/actuator/health/kafka` - Overall Kafka health
- `/actuator/health/kafka-consumers` - Individual consumer health  
- `/actuator/metrics/kafka.consumer.*` - Detailed metrics
- `/actuator/kafkaresiliency/stats` - Processing statistics

## Migration Guide

### From Spring Kafka

```java
// Before (Spring Kafka)
@KafkaListener(topics = "orders", groupId = "order-service")
public void handleOrder(OrderEvent order) {
    orderService.process(order);
}

// After (KCR)
@ResilientKafkaListener(topic = "orders")
public void handleOrder(ConsumerRecord<String, OrderEvent> record, 
                       ProcessingContext context) throws Exception {
    orderService.process(record.value(), context);
}
```

### From Plain Kafka Consumer

```java
// Before (Plain Kafka)
while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        try {
            processRecord(record);
        } catch (Exception e) {
            // Manual retry logic
        }
    }
}

// After (KCR)  
ResilientKafkaConsumer<String, String> consumer = 
    consumerFactory.createConsumer("topic", String.class, String.class, processor);
consumer.start();
```

## Contributing

Please see [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines on contributing to this project.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Support

For support and questions:
- Create an issue in the GitHub repository
- Check the [troubleshooting guide](#troubleshooting)
- Review the [configuration reference](#configuration-reference)

## Changelog

See [CHANGELOG.md](CHANGELOG.md) for detailed release notes and migration guides.
