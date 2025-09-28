# Microservice Integration Guide for Kafka Consumer Resiliency (KCR)

This guide demonstrates how to integrate the KCR library into a microservice architecture for enterprise-grade message processing.

## 1. Microservice Architecture Overview

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Order Service │    │ Payment Service │    │Inventory Service│
│                 │    │                 │    │                 │
│ ┌─────────────┐ │    │ ┌─────────────┐ │    │ ┌─────────────┐ │
│ │ KCR Consumer│ │    │ │ KCR Consumer│ │    │ │ KCR Consumer│ │
│ └─────────────┘ │    │ └─────────────┘ │    │ └─────────────┘ │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────────────┐
                    │   Apache Kafka      │
                    │                     │
                    │ Topics:             │
                    │ - orders            │
                    │ - payments          │
                    │ - inventory-updates │
                    │ - notifications     │
                    └─────────────────────┘
```

## 2. Service-Specific Integration

### Order Service Integration

The Order Service handles order-related events with high availability requirements.

#### Maven Dependencies
```xml
<dependency>
    <groupId>org.demo.project</groupId>
    <artifactId>kafka-consumer-resiliency</artifactId>
    <version>1.0.0</version>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

#### Configuration
```yaml
# application.yml for Order Service
spring:
  application:
    name: order-service
  profiles:
    active: production

kafka:
  resiliency:
    consumer:
      bootstrap-servers: kafka-cluster:9092
      group-id: order-service-group
      concurrency: 15
      auto-start: true
    circuit-breaker:
      failure-threshold: 60
      timeout: 45s
    retry:
      max-attempts: 5
      initial-delay: 2s
      max-delay: 60s
    auto-scaling:
      enabled: true
      min-threads: 2
      max-threads: 30
      target-cpu-utilization: 75
    dead-letter:
      enabled: true
      topic-suffix: "-order-dlq"
```

### Payment Service Integration

The Payment Service requires financial-grade reliability with strict error handling.

#### Configuration
```yaml
# application.yml for Payment Service
kafka:
  resiliency:
    consumer:
      bootstrap-servers: kafka-cluster:9092
      group-id: payment-service-group
      concurrency: 10
    circuit-breaker:
      failure-threshold: 30  # Stricter threshold for payments
      timeout: 60s
    retry:
      max-attempts: 3
      initial-delay: 5s
      max-delay: 30s
      retryable-exceptions:
        - ".*PaymentGatewayTimeoutException"
        - ".*TemporaryNetworkException"
      non-retryable-exceptions:
        - ".*InsufficientFundsException"
        - ".*InvalidCardException"
    dead-letter:
      enabled: true
      topic-suffix: "-payment-dlq"
      retention-period: 30d  # Longer retention for financial records
```

## 3. Implementation Patterns

### Pattern 1: Domain-Driven Service Structure

```java
@Service
@Component
public class OrderEventService {
    
    private final ResilientKafkaConsumerFactory consumerFactory;
    private final OrderProcessingService orderProcessor;
    private final List<ResilientKafkaConsumer<String, String>> consumers = new ArrayList<>();
    
    @PostConstruct
    public void initializeConsumers() {
        // Order creation events
        createConsumer("order-created", this::handleOrderCreated);
        
        // Order updates
        createConsumer("order-updated", this::handleOrderUpdated);
        
        // Order cancellation
        createConsumer("order-cancelled", this::handleOrderCancelled);
    }
    
    private void createConsumer(String topic, ResilientMessageProcessor<String, String> processor) {
        ResilientKafkaConsumer<String, String> consumer = consumerFactory.createConsumer(
            topic, String.class, String.class, processor
        );
        consumer.start();
        consumers.add(consumer);
    }
    
    private void handleOrderCreated(ConsumerRecord<String, String> record, ProcessingContext context) {
        OrderCreatedEvent event = parseEvent(record.value(), OrderCreatedEvent.class);
        orderProcessor.processNewOrder(event, context);
    }
}
```

### Pattern 2: Multi-Tenant Processing

```java
@Component
public class MultiTenantOrderProcessor implements ResilientMessageProcessor<String, String> {
    
    private final Map<String, OrderService> tenantServices;
    private final TenantContextHolder tenantContext;
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        // Extract tenant ID from message headers or content
        String tenantId = extractTenantId(record);
        
        try {
            // Set tenant context for the processing thread
            tenantContext.setTenantId(tenantId);
            
            // Get tenant-specific service
            OrderService tenantOrderService = tenantServices.get(tenantId);
            if (tenantOrderService == null) {
                throw new UnknownTenantException("Unknown tenant: " + tenantId);
            }
            
            // Process with tenant-specific logic
            OrderEvent order = parseOrderEvent(record.value());
            tenantOrderService.processOrder(order);
            
        } finally {
            // Always clear tenant context
            tenantContext.clear();
        }
    }
}
```

### Pattern 3: Saga Pattern Integration

```java
@Component
public class OrderSagaCoordinator implements ResilientMessageProcessor<String, String> {
    
    private final SagaManager sagaManager;
    private final PaymentService paymentService;
    private final InventoryService inventoryService;
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        SagaEvent event = parseEvent(record.value(), SagaEvent.class);
        
        switch (event.getEventType()) {
            case ORDER_CREATED:
                handleOrderCreated(event);
                break;
            case PAYMENT_COMPLETED:
                handlePaymentCompleted(event);
                break;
            case INVENTORY_RESERVED:
                handleInventoryReserved(event);
                break;
            case SAGA_FAILED:
                handleSagaFailed(event);
                break;
        }
    }
    
    private void handleOrderCreated(SagaEvent event) {
        // Start saga transaction
        String sagaId = sagaManager.startSaga(event.getOrderId());
        
        // Step 1: Reserve inventory
        inventoryService.reserveInventory(event.getOrderId(), event.getItems());
        
        // The saga will continue when inventory reservation completes
    }
}
```

## 4. Cross-Cutting Concerns

### Distributed Tracing

```java
@Component
public class TracedOrderProcessor implements ResilientMessageProcessor<String, String> {
    
    private final Tracer tracer;
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        // Extract trace context from Kafka headers
        SpanContext spanContext = tracer.extract(Format.Builtin.TEXT_MAP, 
                                                new KafkaHeadersExtractor(record.headers()));
        
        // Create child span for processing
        Span span = tracer.buildSpan("order-processing")
                         .asChildOf(spanContext)
                         .withTag("order.id", record.key())
                         .withTag("attempt.number", context.getAttemptNumber())
                         .start();
        
        try (Scope scope = tracer.activateSpan(span)) {
            // Process the order
            processOrder(record, context);
            
        } catch (Exception e) {
            span.setTag("error", true);
            span.log("error.message", e.getMessage());
            throw e;
        } finally {
            span.finish();
        }
    }
}
```

### Security Integration

```java
@Component
public class SecureOrderProcessor implements ResilientMessageProcessor<String, String> {
    
    private final AuthenticationService authService;
    private final AuthorizationService authzService;
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        // Extract security context from message
        String token = extractSecurityToken(record);
        
        // Authenticate
        Authentication auth = authService.authenticate(token);
        if (!auth.isAuthenticated()) {
            throw new SecurityException("Invalid authentication token");
        }
        
        // Authorize
        OrderEvent order = parseOrderEvent(record.value());
        if (!authzService.canAccessOrder(auth.getPrincipal(), order.getCustomerId())) {
            throw new SecurityException("Insufficient permissions");
        }
        
        // Set security context for processing
        SecurityContextHolder.getContext().setAuthentication(auth);
        
        try {
            processOrder(order);
        } finally {
            SecurityContextHolder.clearContext();
        }
    }
}
```

## 5. Deployment Configuration

### Docker Compose for Local Development

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    environment:
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  order-service:
    build: ./order-service
    depends_on:
      - kafka
    environment:
      SPRING_PROFILES_ACTIVE: docker
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
    ports:
      - "8081:8080"

  payment-service:
    build: ./payment-service
    depends_on:
      - kafka
    environment:
      SPRING_PROFILES_ACTIVE: docker
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
    ports:
      - "8082:8080"
```

### Kubernetes Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: order-service
spec:
  replicas: 3
  selector:
    matchLabels:
      app: order-service
  template:
    metadata:
      labels:
        app: order-service
    spec:
      containers:
      - name: order-service
        image: order-service:latest
        ports:
        - containerPort: 8080
        env:
        - name: SPRING_PROFILES_ACTIVE
          value: "kubernetes"
        - name: KAFKA_BOOTSTRAP_SERVERS
          value: "kafka-cluster:9092"
        resources:
          requests:
            memory: "512Mi"
            cpu: "250m"
          limits:
            memory: "1Gi"
            cpu: "500m"
        readinessProbe:
          httpGet:
            path: /actuator/health
            port: 8080
          initialDelaySeconds: 30
        livenessProbe:
          httpGet:
            path: /actuator/health
            port: 8080
          initialDelaySeconds: 60
```

## 6. Monitoring and Observability

### Service-Specific Metrics

```java
@Component
public class MetricsOrderProcessor implements ResilientMessageProcessor<String, String> {
    
    private final MeterRegistry meterRegistry;
    private final Counter processedOrders;
    private final Timer processingTime;
    
    public MetricsOrderProcessor(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.processedOrders = Counter.builder("orders.processed")
                                    .description("Number of orders processed")
                                    .register(meterRegistry);
        this.processingTime = Timer.builder("orders.processing.time")
                                   .description("Order processing time")
                                   .register(meterRegistry);
    }
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        Timer.Sample sample = Timer.start(meterRegistry);
        
        try {
            processOrder(record, context);
            processedOrders.increment(Tags.of("status", "success"));
            
        } catch (Exception e) {
            processedOrders.increment(Tags.of("status", "failure", "error", e.getClass().getSimpleName()));
            throw e;
        } finally {
            sample.stop(processingTime);
        }
    }
}
```

### Health Checks

```java
@Component
public class KafkaConsumerHealthIndicator implements HealthIndicator {
    
    private final List<ResilientKafkaConsumer<?, ?>> consumers;
    
    @Override
    public Health health() {
        Health.Builder builder = Health.up();
        
        for (ResilientKafkaConsumer<?, ?> consumer : consumers) {
            if (!consumer.isHealthy()) {
                return Health.down()
                           .withDetail("consumer", consumer.getConsumerInfo())
                           .build();
            }
        }
        
        return builder.withDetail("consumers", consumers.size()).build();
    }
}
```

## 7. Best Practices for Microservices

### 1. Service Isolation
- Each microservice should have its own consumer group
- Use separate dead letter queues per service
- Configure circuit breakers based on service-specific SLAs

### 2. Event Schema Evolution
```java
@Component
public class SchemaEvolutionProcessor implements ResilientMessageProcessor<String, String> {
    
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) throws Exception {
        // Check schema version from headers
        String schemaVersion = getSchemaVersion(record.headers());
        
        switch (schemaVersion) {
            case "v1":
                processV1Event(record.value());
                break;
            case "v2":
                processV2Event(record.value());
                break;
            default:
                throw new UnsupportedSchemaException("Unsupported schema version: " + schemaVersion);
        }
    }
}
```

### 3. Environment-Specific Configuration
```yaml
# application-production.yml
kafka:
  resiliency:
    consumer:
      concurrency: 20
    circuit-breaker:
      failure-threshold: 50
    auto-scaling:
      max-threads: 50

---
# application-development.yml
kafka:
  resiliency:
    consumer:
      concurrency: 5
    circuit-breaker:
      failure-threshold: 80
    auto-scaling:
      max-threads: 10
```

This integration guide provides a comprehensive approach to using the KCR library in a microservice architecture, ensuring enterprise-grade reliability, observability, and maintainability.
