package org.kafka.resiliency.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.List;
import java.util.ArrayList;

/**
 * Configuration properties for Kafka Consumer Resiliency
 * Provides comprehensive configuration for all resiliency components
 */
@ConfigurationProperties(prefix = "kcr.kafka")
@Validated
public class KafkaResiliencyProperties {

    /**
     * Master enable switch for the resiliency features. Matches ConditionalOnProperty(prefix="kcr.kafka", name="enabled").
     */
    private boolean enabled = true;

    // TODO (backward-compat): Optionally add legacy binding support for previous prefix 'kafka.resiliency'.

    @Valid
    @NestedConfigurationProperty
    private Consumer consumer = new Consumer();

    @Valid
    @NestedConfigurationProperty
    private CircuitBreaker circuitBreaker = new CircuitBreaker();

    @Valid
    @NestedConfigurationProperty
    private Retry retry = new Retry();

    @Valid
    @NestedConfigurationProperty
    private DeadLetter deadLetter = new DeadLetter();

    @Valid
    @NestedConfigurationProperty
    private AutoScaling autoScaling = new AutoScaling();

    @Valid
    @NestedConfigurationProperty
    private Timeout timeout = new Timeout();

    @Valid
    @NestedConfigurationProperty
    private Monitoring monitoring = new Monitoring();

    @Valid
    @NestedConfigurationProperty
    private Backpressure backpressure = new Backpressure();

    // Getters and setters
    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public Consumer getConsumer() { return consumer; }
    public void setConsumer(Consumer consumer) { this.consumer = consumer; }

    public CircuitBreaker getCircuitBreaker() { return circuitBreaker; }
    public void setCircuitBreaker(CircuitBreaker circuitBreaker) { this.circuitBreaker = circuitBreaker; }

    public Retry getRetry() { return retry; }
    public void setRetry(Retry retry) { this.retry = retry; }

    public DeadLetter getDeadLetter() { return deadLetter; }
    public void setDeadLetter(DeadLetter deadLetter) { this.deadLetter = deadLetter; }

    public AutoScaling getAutoScaling() { return autoScaling; }
    public void setAutoScaling(AutoScaling autoScaling) { this.autoScaling = autoScaling; }

    public Timeout getTimeout() { return timeout; }
    public void setTimeout(Timeout timeout) { this.timeout = timeout; }

    public Monitoring getMonitoring() { return monitoring; }
    public void setMonitoring(Monitoring monitoring) { this.monitoring = monitoring; }

    public Backpressure getBackpressure() { return backpressure; }
    public void setBackpressure(Backpressure backpressure) { this.backpressure = backpressure; }

    /**
     * Consumer configuration properties
     */
    public static class Consumer {
        @NotBlank
        private String bootstrapServers = "localhost:9092";

        @NotBlank
        private String groupId = "kcr-consumer-group";

        @Min(1)
        private int concurrency = 10;

        private boolean autoStart = true;

        private String autoOffsetReset = "earliest";

        private boolean enableAutoCommit = false;

        @Min(1)
        private int maxPollRecords = 500;

        @NotNull
        private Duration sessionTimeout = Duration.ofSeconds(30);

        @NotNull
        private Duration heartbeatInterval = Duration.ofSeconds(3);

        @NotNull
        private Duration maxPollInterval = Duration.ofMinutes(5);

        // Getters and setters
        public String getBootstrapServers() { return bootstrapServers; }
        public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

        public String getGroupId() { return groupId; }
        public void setGroupId(String groupId) { this.groupId = groupId; }

        public int getConcurrency() { return concurrency; }
        public void setConcurrency(int concurrency) { this.concurrency = concurrency; }

        public boolean isAutoStart() { return autoStart; }
        public void setAutoStart(boolean autoStart) { this.autoStart = autoStart; }

        public String getAutoOffsetReset() { return autoOffsetReset; }
        public void setAutoOffsetReset(String autoOffsetReset) { this.autoOffsetReset = autoOffsetReset; }

        public boolean isEnableAutoCommit() { return enableAutoCommit; }
        public void setEnableAutoCommit(boolean enableAutoCommit) { this.enableAutoCommit = enableAutoCommit; }

        public int getMaxPollRecords() { return maxPollRecords; }
        public void setMaxPollRecords(int maxPollRecords) { this.maxPollRecords = maxPollRecords; }

        public Duration getSessionTimeout() { return sessionTimeout; }
        public void setSessionTimeout(Duration sessionTimeout) { this.sessionTimeout = sessionTimeout; }

        public Duration getHeartbeatInterval() { return heartbeatInterval; }
        public void setHeartbeatInterval(Duration heartbeatInterval) { this.heartbeatInterval = heartbeatInterval; }

        public Duration getMaxPollInterval() { return maxPollInterval; }
        public void setMaxPollInterval(Duration maxPollInterval) { this.maxPollInterval = maxPollInterval; }

        public java.util.Properties getAdminClientProperties() {
            java.util.Properties props = new java.util.Properties();
            props.put("bootstrap.servers", bootstrapServers);
            return props;
        }
    }

    /**
     * Circuit breaker configuration properties
     */
    public static class CircuitBreaker {
        private boolean enabled = true;

        @Min(1)
        private int failureThreshold = 5;

        @NotNull
        private Duration timeout = Duration.ofSeconds(60);

        @Min(1)
        private int minimumNumberOfCalls = 10;

        private double failureRateThreshold = 50.0;

        @NotNull
        private Duration waitDurationInOpenState = Duration.ofSeconds(30);

        @Min(1)
        private int halfOpenMaxCalls = 1; // New: number of probe calls allowed in HALF_OPEN

        @Min(1)
        private int slidingWindowSize = 100; // New: number of recent calls to evaluate failure rate

        // Getters and setters
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public int getFailureThreshold() { return failureThreshold; }
        public void setFailureThreshold(int failureThreshold) { this.failureThreshold = failureThreshold; }

        public Duration getTimeout() { return timeout; }
        public void setTimeout(Duration timeout) { this.timeout = timeout; }

        public int getMinimumNumberOfCalls() { return minimumNumberOfCalls; }
        public void setMinimumNumberOfCalls(int minimumNumberOfCalls) { this.minimumNumberOfCalls = minimumNumberOfCalls; }

        public double getFailureRateThreshold() { return failureRateThreshold; }
        public void setFailureRateThreshold(double failureRateThreshold) { this.failureRateThreshold = failureRateThreshold; }

        public Duration getWaitDurationInOpenState() { return waitDurationInOpenState; }
        public void setWaitDurationInOpenState(Duration waitDurationInOpenState) { this.waitDurationInOpenState = waitDurationInOpenState; }

        public int getHalfOpenMaxCalls() { return halfOpenMaxCalls; }
        public void setHalfOpenMaxCalls(int halfOpenMaxCalls) { this.halfOpenMaxCalls = halfOpenMaxCalls; }
        public int getSlidingWindowSize() { return slidingWindowSize; }
        public void setSlidingWindowSize(int slidingWindowSize) { this.slidingWindowSize = slidingWindowSize; }
    }

    /**
     * Retry configuration properties
     */
    public static class Retry {
        private boolean enabled = true;

        @Min(1)
        private int maxAttempts = 3;

        @NotNull
        private Duration initialDelay = Duration.ofSeconds(1);

        @NotNull
        private Duration maxDelay = Duration.ofMinutes(5);

        private double multiplier = 2.0;

        private boolean enableJitter = true;

        private List<String> retryableExceptions = new ArrayList<>();

        private List<String> nonRetryableExceptions = new ArrayList<>();

        // Getters and setters
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public int getMaxAttempts() { return maxAttempts; }
        public void setMaxAttempts(int maxAttempts) { this.maxAttempts = maxAttempts; }

        public Duration getInitialDelay() { return initialDelay; }
        public void setInitialDelay(Duration initialDelay) { this.initialDelay = initialDelay; }

        public Duration getMaxDelay() { return maxDelay; }
        public void setMaxDelay(Duration maxDelay) { this.maxDelay = maxDelay; }

        public double getMultiplier() { return multiplier; }
        public void setMultiplier(double multiplier) { this.multiplier = multiplier; }

        public boolean isEnableJitter() { return enableJitter; }
        public void setEnableJitter(boolean enableJitter) { this.enableJitter = enableJitter; }

        public List<String> getRetryableExceptions() { return retryableExceptions; }
        public void setRetryableExceptions(List<String> retryableExceptions) { this.retryableExceptions = retryableExceptions; }

        public List<String> getNonRetryableExceptions() { return nonRetryableExceptions; }
        public void setNonRetryableExceptions(List<String> nonRetryableExceptions) { this.nonRetryableExceptions = nonRetryableExceptions; }
    }

    /**
     * Dead letter queue configuration properties
     */
    public static class DeadLetter {
        private boolean enabled = true;

        @NotBlank
        private String topicPrefix = "dlq-";

        private String topicSuffix = "";

        private boolean autoCreateTopics = true;

        private boolean failOnDlqError = false;

        private List<String> excludedTopics = new ArrayList<>();

        // Getters and setters
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public String getTopicPrefix() { return topicPrefix; }
        public void setTopicPrefix(String topicPrefix) { this.topicPrefix = topicPrefix; }

        public String getTopicSuffix() { return topicSuffix; }
        public void setTopicSuffix(String topicSuffix) { this.topicSuffix = topicSuffix; }

        public boolean isAutoCreateTopics() { return autoCreateTopics; }
        public void setAutoCreateTopics(boolean autoCreateTopics) { this.autoCreateTopics = autoCreateTopics; }

        public boolean isFailOnDlqError() { return failOnDlqError; }
        public void setFailOnDlqError(boolean failOnDlqError) { this.failOnDlqError = failOnDlqError; }

        public List<String> getExcludedTopics() { return excludedTopics; }
        public void setExcludedTopics(List<String> excludedTopics) { this.excludedTopics = excludedTopics; }

        public java.util.Properties getProducerProperties() {
            java.util.Properties props = new java.util.Properties();
            props.put("bootstrap.servers", "localhost:9092");
            props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("acks", "all");
            props.put("retries", 3);
            return props;
        }
    }

    /**
     * Auto-scaling configuration properties
     */
    public static class AutoScaling {
        private boolean enabled = true;

        @Min(1)
        private int minThreads = 1;

        @Min(1)
        private int maxThreads = 20;

        @Min(1)
        private int targetCpuUtilization = 70;

        @NotNull
        private Duration evaluationInterval = Duration.ofSeconds(30);

        @NotNull
        private Duration scaleUpCooldown = Duration.ofMinutes(2);

        @NotNull
        private Duration scaleDownCooldown = Duration.ofMinutes(5);

        private double scaleUpThreshold = 80.0;

        private double scaleDownThreshold = 30.0;

        // Getters and setters
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }

        public int getMinThreads() { return minThreads; }
        public void setMinThreads(int minThreads) { this.minThreads = minThreads; }

        public int getMaxThreads() { return maxThreads; }
        public void setMaxThreads(int maxThreads) { this.maxThreads = maxThreads; }

        public int getTargetCpuUtilization() { return targetCpuUtilization; }
        public void setTargetCpuUtilization(int targetCpuUtilization) { this.targetCpuUtilization = targetCpuUtilization; }

        public Duration getEvaluationInterval() { return evaluationInterval; }
        public void setEvaluationInterval(Duration evaluationInterval) { this.evaluationInterval = evaluationInterval; }

        public Duration getScaleUpCooldown() { return scaleUpCooldown; }
        public void setScaleUpCooldown(Duration scaleUpCooldown) { this.scaleUpCooldown = scaleUpCooldown; }

        public Duration getScaleDownCooldown() { return scaleDownCooldown; }
        public void setScaleDownCooldown(Duration scaleDownCooldown) { this.scaleDownCooldown = scaleDownCooldown; }

        public double getScaleUpThreshold() { return scaleUpThreshold; }
        public void setScaleUpThreshold(double scaleUpThreshold) { this.scaleUpThreshold = scaleUpThreshold; }

        public double getScaleDownThreshold() { return scaleDownThreshold; }
        public void setScaleDownThreshold(double scaleDownThreshold) { this.scaleDownThreshold = scaleDownThreshold; }
    }

    /**
     * Timeout configuration properties
     */
    public static class Timeout {
        @NotNull
        private Duration processing = Duration.ofMinutes(2);

        @NotNull
        private Duration connection = Duration.ofSeconds(30);

        @NotNull
        private Duration metadata = Duration.ofSeconds(10);

        // Getters and setters
        public Duration getProcessing() { return processing; }
        public void setProcessing(Duration processing) { this.processing = processing; }

        public Duration getConnection() { return connection; }
        public void setConnection(Duration connection) { this.connection = connection; }

        public Duration getMetadata() { return metadata; }
        public void setMetadata(Duration metadata) { this.metadata = metadata; }
    }

    /**
     * Monitoring configuration properties
     */
    public static class Monitoring {
        @NotNull
        private Duration lagCheckInterval = Duration.ofSeconds(30);

        @Min(1)
        private long lagWarningThreshold = 1000;

        @Min(1)
        private long lagCriticalThreshold = 10000;

        // Getters and setters
        public Duration getLagCheckInterval() { return lagCheckInterval; }
        public void setLagCheckInterval(Duration lagCheckInterval) { this.lagCheckInterval = lagCheckInterval; }

        public long getLagWarningThreshold() { return lagWarningThreshold; }
        public void setLagWarningThreshold(long lagWarningThreshold) { this.lagWarningThreshold = lagWarningThreshold; }

        public long getLagCriticalThreshold() { return lagCriticalThreshold; }
        public void setLagCriticalThreshold(long lagCriticalThreshold) { this.lagCriticalThreshold = lagCriticalThreshold; }
    }

    public static class Backpressure {
        @Min(1)
        private int maxGlobalConcurrentMessages = 1000;

        @Min(1)
        private double maxMemoryUsagePercent = 85.0;

        @NotNull
        private Duration permitTimeout = Duration.ofSeconds(5);

        // Getters and setters
        public int getMaxGlobalConcurrentMessages() { return maxGlobalConcurrentMessages; }
        public void setMaxGlobalConcurrentMessages(int maxGlobalConcurrentMessages) { this.maxGlobalConcurrentMessages = maxGlobalConcurrentMessages; }

        public double getMaxMemoryUsagePercent() { return maxMemoryUsagePercent; }
        public void setMaxMemoryUsagePercent(double maxMemoryUsagePercent) { this.maxMemoryUsagePercent = maxMemoryUsagePercent; }

        public Duration getPermitTimeout() { return permitTimeout; }
        public void setPermitTimeout(Duration permitTimeout) { this.permitTimeout = permitTimeout; }
    }
}
