# Kafka Consumer Resiliency (KCR) Library

A world-class, enterprise-grade Kafka consumer library with intelligent auto-scaling, circuit breaking, and retry mechanisms. Implements patterns from AWS SQS, Google Cloud Pub/Sub, and Netflix Hystrix for production-ready message consumption.

## 🚀 Key Features

- **Enterprise-Grade Resiliency**: AWS-style auto-scaling, Netflix Hystrix circuit breaking
- **Advanced Retry Patterns**: Google Cloud Pub/Sub style exponential backoff with jitter
- **Production Monitoring**: Comprehensive metrics and health checks
- **Spring Boot Integration**: Zero-configuration setup with auto-configuration
- **Dead Letter Queue Support**: Automatic failure handling and message routing
- **Async Processing**: CompletableFuture-based asynchronous message processing

## 📦 Installation

Add to your `pom.xml`:

```xml
<dependency>
    <groupId>org.demo.project</groupId>
    <artifactId>kafka-consumer-resiliency</artifactId>
    <version>1.0.0</version>
</dependency>
```

## 🔧 Quick Start

```yaml
# application.yml
kafka:
  resiliency:
    consumer:
      bootstrap-servers: localhost:9092
      group-id: my-consumer-group
    circuit-breaker:
      failure-threshold: 50
    retry:
      max-attempts: 3
```

```java
@Component
public class OrderProcessor implements ResilientMessageProcessor<String, String> {
    @Override
    public void process(ConsumerRecord<String, String> record, ProcessingContext context) {
        // Your business logic here
    }
}
```

## 📚 Documentation

- [Full Documentation](README.md)
- [Microservice Integration Guide](MICROSERVICE_INTEGRATION_GUIDE.md)
- [Failure Scenarios](FAILURE_SCENARIOS.md)
- [Competitive Analysis](COMPETITIVE_ANALYSIS.md)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🏢 Enterprise Support

For enterprise support, consulting, and custom implementations, please contact the maintainers.
