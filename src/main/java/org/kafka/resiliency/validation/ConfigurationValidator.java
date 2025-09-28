package org.kafka.resiliency.validation;

import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Comprehensive configuration validation for Kafka Consumer Resiliency
 * Validates configuration at startup and provides recommendations
 */
@Component
public class ConfigurationValidator {

    private static final Logger logger = LoggerFactory.getLogger(ConfigurationValidator.class);

    private final Validator validator;

    public ConfigurationValidator(Validator validator) {
        this.validator = validator;
    }

    /**
     * Validate configuration and return validation results
     */
    public ValidationResult validateConfiguration(KafkaResiliencyProperties properties) {
        ValidationResult result = new ValidationResult();

        // Bean validation
        Set<ConstraintViolation<KafkaResiliencyProperties>> violations = validator.validate(properties);
        for (ConstraintViolation<KafkaResiliencyProperties> violation : violations) {
            result.addError("Configuration validation failed: " + violation.getPropertyPath() +
                          " " + violation.getMessage());
        }

        // Business logic validation
        validateRetryConfiguration(properties, result);
        validateCircuitBreakerConfiguration(properties, result);
        validateAutoScalingConfiguration(properties, result);
        validatePerformanceConfiguration(properties, result);

        // Security validation
        validateSecurityConfiguration(properties, result);

        if (result.hasErrors()) {
            logger.error("Configuration validation failed with {} errors", result.getErrors().size());
            result.getErrors().forEach(error -> logger.error("  - {}", error));
        } else {
            logger.info("Configuration validation passed successfully");
        }

        // Add recommendations
        addConfigurationRecommendations(properties, result);

        return result;
    }

    private void validateRetryConfiguration(KafkaResiliencyProperties properties, ValidationResult result) {
        var retry = properties.getRetry();

        if (retry.getMaxAttempts() > 20) {
            result.addWarning("High retry count (" + retry.getMaxAttempts() + ") may cause excessive delays");
        }

        if (retry.getMultiplier() > 5.0) {
            result.addWarning("High backoff multiplier (" + retry.getMultiplier() +
                            ") may cause exponential explosion in retry delays");
        }

        Duration maxDelay = Duration.ofMillis((long) (retry.getInitialDelay().toMillis() *
                                            Math.pow(retry.getMultiplier(), retry.getMaxAttempts())));
        if (maxDelay.toMinutes() > 60) {
            result.addWarning("Maximum retry delay exceeds 60 minutes, consider reducing retry parameters");
        }
    }

    private void validateCircuitBreakerConfiguration(KafkaResiliencyProperties properties, ValidationResult result) {
        var circuitBreaker = properties.getCircuitBreaker();

        if (circuitBreaker.getFailureRateThreshold() < 10) {
            result.addWarning("Very low failure rate threshold (" + circuitBreaker.getFailureRateThreshold() +
                            "%) may cause frequent circuit breaker trips");
        }

        if (circuitBreaker.getWaitDurationInOpenState().toMinutes() > 10) {
            result.addWarning("Long circuit breaker open duration (" +
                            circuitBreaker.getWaitDurationInOpenState().toMinutes() +
                            " minutes) may impact system recovery");
        }
    }

    private void validateAutoScalingConfiguration(KafkaResiliencyProperties properties, ValidationResult result) {
        var autoScaling = properties.getAutoScaling();

        if (autoScaling.getMaxThreads() > 100) {
            result.addWarning("Very high max threads (" + autoScaling.getMaxThreads() +
                            ") may overwhelm downstream systems");
        }

        if (autoScaling.getScaleUpThreshold() > 90) {
            result.addWarning("High scale-up threshold (" + autoScaling.getScaleUpThreshold() +
                            "%) may cause scaling delays");
        }

        if (autoScaling.getScaleDownThreshold() < 20) {
            result.addWarning("Low scale-down threshold (" + autoScaling.getScaleDownThreshold() +
                            "%) may cause frequent scaling oscillation");
        }
    }

    private void validatePerformanceConfiguration(KafkaResiliencyProperties properties, ValidationResult result) {
        var consumer = properties.getConsumer();

        if (consumer.getMaxPollRecords() > 10000) {
            result.addWarning("Very high max poll records (" + consumer.getMaxPollRecords() +
                            ") may cause memory issues and long processing times");
        }

        if (consumer.getSessionTimeout().toSeconds() < 30) {
            result.addWarning("Short session timeout (" + consumer.getSessionTimeout().toSeconds() +
                            "s) may cause frequent rebalancing");
        }
    }

    private void validateSecurityConfiguration(KafkaResiliencyProperties properties, ValidationResult result) {
        // This would validate security settings when they're available
        // For now, just log that security validation would happen here
        logger.debug("Security configuration validation - would validate SSL, SASL, OAuth settings");
    }

    private void addConfigurationRecommendations(KafkaResiliencyProperties properties, ValidationResult result) {
        // Production readiness recommendations
        result.addRecommendation("Enable health checks and metrics collection for production monitoring");
        result.addRecommendation("Configure dead letter queue for failed message handling");
        result.addRecommendation("Set up alerting for circuit breaker state changes");
        result.addRecommendation("Enable distributed tracing for end-to-end visibility");

        // Performance recommendations
        if (properties.getConsumer().getMaxPollRecords() < 100) {
            result.addRecommendation("Consider increasing max poll records for better throughput");
        }

        // Security recommendations
        result.addRecommendation("Enable SSL/TLS encryption for production environments");
        result.addRecommendation("Use SASL authentication for secure access control");
    }

    /**
     * Validation result container
     */
    public static class ValidationResult {
        private final List<String> errors = new ArrayList<>();
        private final List<String> warnings = new ArrayList<>();
        private final List<String> recommendations = new ArrayList<>();

        public void addError(String error) {
            errors.add(error);
        }

        public void addWarning(String warning) {
            warnings.add(warning);
        }

        public void addRecommendation(String recommendation) {
            recommendations.add(recommendation);
        }

        public boolean hasErrors() {
            return !errors.isEmpty();
        }

        public boolean hasWarnings() {
            return !warnings.isEmpty();
        }

        public List<String> getErrors() {
            return new ArrayList<>(errors);
        }

        public List<String> getWarnings() {
            return new ArrayList<>(warnings);
        }

        public List<String> getRecommendations() {
            return new ArrayList<>(recommendations);
        }

        public boolean isValid() {
            return errors.isEmpty();
        }
    }
}
