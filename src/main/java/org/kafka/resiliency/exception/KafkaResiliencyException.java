package org.kafka.resiliency.exception;

/**
 * Custom exception hierarchy for Kafka Consumer Resiliency Library
 * Implements exception patterns from AWS SDK, Google Cloud, and Netflix for
 * precise error handling and intelligent retry decisions
 */
public class KafkaResiliencyException extends RuntimeException {

    private final ErrorCode errorCode;
    private final boolean retryable;
    private final String topicName;

    public KafkaResiliencyException(ErrorCode errorCode, String message, String topicName) {
        super(message);
        this.errorCode = errorCode;
        this.retryable = errorCode.isRetryable();
        this.topicName = topicName;
    }

    public KafkaResiliencyException(ErrorCode errorCode, String message, String topicName, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
        this.retryable = errorCode.isRetryable();
        this.topicName = topicName;
    }

    public ErrorCode getErrorCode() {
        return errorCode;
    }

    public boolean isRetryable() {
        return retryable;
    }

    public String getTopicName() {
        return topicName;
    }

    /**
     * Error codes following AWS and Google Cloud error classification patterns
     */
    public enum ErrorCode {
        // Network and connectivity errors (retryable)
        NETWORK_ERROR(true, "Network connectivity issue"),
        TIMEOUT_ERROR(true, "Operation timed out"),
        CONNECTION_ERROR(true, "Connection failed"),

        // Kafka broker errors (retryable)
        BROKER_NOT_AVAILABLE(true, "Kafka broker not available"),
        LEADER_NOT_AVAILABLE(true, "Partition leader not available"),
        METADATA_ERROR(true, "Kafka metadata error"),

        // Circuit breaker errors (not retryable immediately)
        CIRCUIT_BREAKER_OPEN(false, "Circuit breaker is open"),

        // Processing errors (depends on context)
        PROCESSING_ERROR(true, "Message processing failed"),
        SERIALIZATION_ERROR(false, "Message serialization/deserialization failed"),

        // Configuration errors (not retryable)
        CONFIGURATION_ERROR(false, "Configuration error"),
        AUTHENTICATION_ERROR(false, "Authentication failed"),
        AUTHORIZATION_ERROR(false, "Authorization failed"),

        // Resource errors (may be retryable)
        RESOURCE_EXHAUSTED(true, "Resource exhausted"),
        QUOTA_EXCEEDED(true, "Quota exceeded"),

        // Internal errors
        INTERNAL_ERROR(true, "Internal system error"),
        UNKNOWN_ERROR(true, "Unknown error");

        private final boolean retryable;
        private final String description;

        ErrorCode(boolean retryable, String description) {
            this.retryable = retryable;
            this.description = description;
        }

        public boolean isRetryable() {
            return retryable;
        }

        public String getDescription() {
            return description;
        }
    }

    /**
     * Factory class for creating specific exception types
     * Following the factory pattern used by AWS SDK and Google Cloud libraries
     */
    public static class Factory {

        public static KafkaResiliencyException networkError(String topicName, String details) {
            return new KafkaResiliencyException(ErrorCode.NETWORK_ERROR,
                "Network error for topic " + topicName + ": " + details, topicName);
        }

        public static KafkaResiliencyException timeoutError(String topicName, String operation) {
            return new KafkaResiliencyException(ErrorCode.TIMEOUT_ERROR,
                "Timeout during " + operation + " for topic " + topicName, topicName);
        }

        public static KafkaResiliencyException circuitBreakerOpen(String topicName) {
            return new KafkaResiliencyException(ErrorCode.CIRCUIT_BREAKER_OPEN,
                "Circuit breaker is open for topic " + topicName, topicName);
        }

        public static KafkaResiliencyException processingError(String topicName, String details, Throwable cause) {
            return new KafkaResiliencyException(ErrorCode.PROCESSING_ERROR,
                "Processing error for topic " + topicName + ": " + details, topicName, cause);
        }

        public static KafkaResiliencyException brokerNotAvailable(String topicName) {
            return new KafkaResiliencyException(ErrorCode.BROKER_NOT_AVAILABLE,
                "Kafka broker not available for topic " + topicName, topicName);
        }

        public static KafkaResiliencyException configurationError(String topicName, String configIssue) {
            return new KafkaResiliencyException(ErrorCode.CONFIGURATION_ERROR,
                "Configuration error for topic " + topicName + ": " + configIssue, topicName);
        }

        public static KafkaResiliencyException authenticationError(String topicName) {
            return new KafkaResiliencyException(ErrorCode.AUTHENTICATION_ERROR,
                "Authentication failed for topic " + topicName, topicName);
        }

        public static KafkaResiliencyException serializationError(String topicName, String details, Throwable cause) {
            return new KafkaResiliencyException(ErrorCode.SERIALIZATION_ERROR,
                "Serialization error for topic " + topicName + ": " + details, topicName, cause);
        }

        public static KafkaResiliencyException resourceExhausted(String topicName, String resource) {
            return new KafkaResiliencyException(ErrorCode.RESOURCE_EXHAUSTED,
                "Resource exhausted (" + resource + ") for topic " + topicName, topicName);
        }

        public static KafkaResiliencyException wrap(String topicName, Throwable cause) {
            if (cause instanceof KafkaResiliencyException) {
                return (KafkaResiliencyException) cause;
            }

            // Intelligent error mapping based on exception type and message
            ErrorCode errorCode = mapToErrorCode(cause);
            return new KafkaResiliencyException(errorCode,
                "Wrapped exception for topic " + topicName + ": " + cause.getMessage(),
                topicName, cause);
        }

        private static ErrorCode mapToErrorCode(Throwable cause) {
            String className = cause.getClass().getSimpleName().toLowerCase();
            String message = cause.getMessage() != null ? cause.getMessage().toLowerCase() : "";

            // Network-related exceptions
            if (className.contains("timeout") || message.contains("timeout")) {
                return ErrorCode.TIMEOUT_ERROR;
            }
            if (className.contains("connection") || message.contains("connection")) {
                return ErrorCode.CONNECTION_ERROR;
            }
            if (className.contains("network") || message.contains("network")) {
                return ErrorCode.NETWORK_ERROR;
            }

            // Kafka-specific exceptions
            if (className.contains("notleader") || message.contains("not leader")) {
                return ErrorCode.LEADER_NOT_AVAILABLE;
            }
            if (className.contains("broker") || message.contains("broker")) {
                return ErrorCode.BROKER_NOT_AVAILABLE;
            }

            // Authentication/Authorization
            if (className.contains("auth") || message.contains("unauthorized") || message.contains("forbidden")) {
                return ErrorCode.AUTHENTICATION_ERROR;
            }

            // Serialization
            if (className.contains("serialization") || className.contains("deserialization")) {
                return ErrorCode.SERIALIZATION_ERROR;
            }

            // Resource issues
            if (message.contains("quota") || message.contains("limit") || message.contains("exhausted")) {
                return ErrorCode.RESOURCE_EXHAUSTED;
            }

            // Default to processing error
            return ErrorCode.PROCESSING_ERROR;
        }
    }
}
