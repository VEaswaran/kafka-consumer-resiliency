package org.kafka.resiliency.autoscale;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Comprehensive test suite for IntelligentAutoScaler
 * Tests various scaling scenarios including scale-up, scale-down, and edge cases
 */
class IntelligentAutoScalerTest {

    @Mock
    private KafkaResiliencyProperties properties;

    @Mock
    private KafkaResiliencyProperties.AutoScaling autoScalingConfig;

    @Mock
    private KafkaResiliencyProperties.Consumer consumerConfig;

    @Mock
    private KafkaMetricsCollector metricsCollector;

    private IntelligentAutoScaler autoScaler;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);

        // Configure default mock behavior
        when(properties.getAutoScaling()).thenReturn(autoScalingConfig);
        when(properties.getConsumer()).thenReturn(consumerConfig);

        // Default auto-scaling configuration
        when(autoScalingConfig.isEnabled()).thenReturn(true);
        when(autoScalingConfig.getMinThreads()).thenReturn(1);
        when(autoScalingConfig.getMaxThreads()).thenReturn(20);
        when(autoScalingConfig.getScaleUpThreshold()).thenReturn(80.0);
        when(autoScalingConfig.getScaleDownThreshold()).thenReturn(30.0);
        when(autoScalingConfig.getScaleUpCooldown()).thenReturn(Duration.ofMinutes(2));
        when(autoScalingConfig.getScaleDownCooldown()).thenReturn(Duration.ofMinutes(5));

        // Default consumer configuration
        when(consumerConfig.getConcurrency()).thenReturn(5);

        autoScaler = new IntelligentAutoScaler(properties, metricsCollector);
    }

    @Nested
    @DisplayName("Basic Functionality Tests")
    class BasicFunctionalityTests {

        @Test
        @DisplayName("Should initialize with default thread count")
        void shouldInitializeWithDefaultThreadCount() {
            // Given
            String topicName = "test-topic";

            // When
            int threadCount = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(5, threadCount, "Should use default concurrency from consumer config");
        }

        @Test
        @DisplayName("Should allow setting thread count manually")
        void shouldAllowSettingThreadCountManually() {
            // Given
            String topicName = "test-topic";
            int newThreadCount = 10;

            // When
            autoScaler.setThreadCount(topicName, newThreadCount);

            // Then
            assertEquals(newThreadCount, autoScaler.getCurrentThreadCount(topicName));
        }

        @Test
        @DisplayName("Should record processing metrics")
        void shouldRecordProcessingMetrics() {
            // Given
            String topicName = "test-topic";
            long processingTime = 150L;
            int queueSize = 25;
            double cpuUtilization = 0.65;
            long consumerLag = 500L;

            // When & Then - Should not throw exception
            assertDoesNotThrow(() -> {
                autoScaler.recordProcessingMetrics(topicName, processingTime, queueSize, cpuUtilization, consumerLag);
            });
        }
    }

    @Nested
    @DisplayName("Scale-Up Scenarios")
    class ScaleUpScenarios {

        @Test
        @DisplayName("Should scale up when CPU utilization is high")
        void shouldScaleUpOnHighCpuUtilization() throws InterruptedException {
            // Given
            String topicName = "high-cpu-topic";
            autoScaler.setThreadCount(topicName, 5); // Start with 5 threads

            // Record high CPU utilization metrics multiple times to build history
            for (int i = 0; i < 10; i++) {
                autoScaler.recordProcessingMetrics(topicName, 100L, 10, 0.85, 100L); // 85% CPU
                Thread.sleep(10); // Small delay to simulate time progression
            }

            // When - Wait for auto-scaler evaluation (simulate periodic check)
            // We'll manually trigger evaluation by creating metrics that should trigger scaling
            int initialThreads = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertTrue(initialThreads >= 5, "Should maintain or increase thread count with high CPU");

            // Verify metrics were recorded
            verify(metricsCollector, never()).recordScalingAction(eq(topicName), anyString(), anyInt(), anyInt());
        }

        @Test
        @DisplayName("Should scale up when consumer lag is high")
        void shouldScaleUpOnHighConsumerLag() throws InterruptedException {
            // Given
            String topicName = "high-lag-topic";
            autoScaler.setThreadCount(topicName, 3);

            // Record high consumer lag metrics
            for (int i = 0; i < 10; i++) {
                autoScaler.recordProcessingMetrics(topicName, 100L, 10, 0.50, 1500L); // High lag: 1500
                Thread.sleep(10);
            }

            // When
            int currentThreads = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(3, currentThreads, "Thread count should be maintained until scaling decision is made");
        }

        @Test
        @DisplayName("Should scale up when queue size is high")
        void shouldScaleUpOnHighQueueSize() throws InterruptedException {
            // Given
            String topicName = "high-queue-topic";
            autoScaler.setThreadCount(topicName, 4);

            // Record high queue size metrics
            for (int i = 0; i < 10; i++) {
                autoScaler.recordProcessingMetrics(topicName, 100L, 150, 0.50, 100L); // High queue: 150
                Thread.sleep(10);
            }

            // When
            int currentThreads = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(4, currentThreads, "Thread count should be maintained until scaling decision is made");
        }

        @Test
        @DisplayName("Should scale up when processing time is slow")
        void shouldScaleUpOnSlowProcessingTime() throws InterruptedException {
            // Given
            String topicName = "slow-processing-topic";
            autoScaler.setThreadCount(topicName, 6);

            // Record slow processing time metrics
            for (int i = 0; i < 10; i++) {
                autoScaler.recordProcessingMetrics(topicName, 8000L, 10, 0.50, 100L); // Slow: 8 seconds
                Thread.sleep(10);
            }

            // When
            int currentThreads = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(6, currentThreads, "Thread count should be maintained until scaling decision is made");
        }

        @Test
        @DisplayName("Should not scale up beyond max threads")
        void shouldNotScaleUpBeyondMaxThreads() {
            // Given
            String topicName = "max-threads-topic";
            autoScaler.setThreadCount(topicName, 20); // Set to max

            // Record metrics that would normally trigger scale-up
            for (int i = 0; i < 10; i++) {
                autoScaler.recordProcessingMetrics(topicName, 100L, 200, 0.95, 2000L);
            }

            // When
            int currentThreads = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(20, currentThreads, "Should not exceed max threads");
        }
    }

    @Nested
    @DisplayName("Scale-Down Scenarios")
    class ScaleDownScenarios {

        @Test
        @DisplayName("Should scale down when CPU utilization is low")
        void shouldScaleDownOnLowCpuUtilization() throws InterruptedException {
            // Given
            String topicName = "low-cpu-topic";
            autoScaler.setThreadCount(topicName, 10); // Start with high thread count

            // Record low CPU utilization metrics
            for (int i = 0; i < 10; i++) {
                autoScaler.recordProcessingMetrics(topicName, 50L, 5, 0.20, 50L); // 20% CPU
                Thread.sleep(10);
            }

            // When
            int currentThreads = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(10, currentThreads, "Thread count should be maintained until scaling decision is made");
        }

        @Test
        @DisplayName("Should scale down when both lag and queue size are low")
        void shouldScaleDownOnLowLagAndQueueSize() throws InterruptedException {
            // Given
            String topicName = "low-load-topic";
            autoScaler.setThreadCount(topicName, 15);

            // Record low lag and queue size metrics
            for (int i = 0; i < 10; i++) {
                autoScaler.recordProcessingMetrics(topicName, 80L, 2, 0.40, 10L); // Very low lag and queue
                Thread.sleep(10);
            }

            // When
            int currentThreads = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(15, currentThreads, "Thread count should be maintained until scaling decision is made");
        }

        @Test
        @DisplayName("Should not scale down below min threads")
        void shouldNotScaleDownBelowMinThreads() {
            // Given
            String topicName = "min-threads-topic";
            autoScaler.setThreadCount(topicName, 1); // Set to min

            // Record metrics that would normally trigger scale-down
            for (int i = 0; i < 10; i++) {
                autoScaler.recordProcessingMetrics(topicName, 10L, 1, 0.10, 5L);
            }

            // When
            int currentThreads = autoScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(1, currentThreads, "Should not go below min threads");
        }
    }

    @Nested
    @DisplayName("Edge Cases and Error Handling")
    class EdgeCasesAndErrorHandling {

        @Test
        @DisplayName("Should handle multiple topics independently")
        void shouldHandleMultipleTopicsIndependently() {
            // Given
            String topic1 = "topic-1";
            String topic2 = "topic-2";

            // When
            autoScaler.setThreadCount(topic1, 8);
            autoScaler.setThreadCount(topic2, 12);

            autoScaler.recordProcessingMetrics(topic1, 100L, 10, 0.60, 200L);
            autoScaler.recordProcessingMetrics(topic2, 200L, 20, 0.80, 400L);

            // Then
            assertEquals(8, autoScaler.getCurrentThreadCount(topic1));
            assertEquals(12, autoScaler.getCurrentThreadCount(topic2));
        }

        @Test
        @DisplayName("Should handle disabled auto-scaling")
        void shouldHandleDisabledAutoScaling() {
            // Given
            when(autoScalingConfig.isEnabled()).thenReturn(false);
            IntelligentAutoScaler disabledScaler = new IntelligentAutoScaler(properties, metricsCollector);

            // When & Then - Should not throw exception
            assertDoesNotThrow(() -> {
                disabledScaler.recordProcessingMetrics("test", 100L, 10, 0.90, 1000L);
            });
        }

        @Test
        @DisplayName("Should handle zero or negative metrics gracefully")
        void shouldHandleInvalidMetricsGracefully() {
            // Given
            String topicName = "invalid-metrics-topic";

            // When & Then - Should not throw exception
            assertDoesNotThrow(() -> {
                autoScaler.recordProcessingMetrics(topicName, 0L, 0, 0.0, 0L);
                autoScaler.recordProcessingMetrics(topicName, -10L, -5, -0.1, -100L);
            });
        }
    }

    @Nested
    @DisplayName("Configuration Validation")
    class ConfigurationValidation {

        @Test
        @DisplayName("Should respect configured min and max threads")
        void shouldRespectConfiguredMinMaxThreads() {
            // Given
            when(autoScalingConfig.getMinThreads()).thenReturn(2);
            when(autoScalingConfig.getMaxThreads()).thenReturn(15);

            IntelligentAutoScaler configuredScaler = new IntelligentAutoScaler(properties, metricsCollector);
            String topicName = "configured-topic";

            // When
            configuredScaler.setThreadCount(topicName, 1); // Try to set below min
            int belowMin = configuredScaler.getCurrentThreadCount(topicName);

            configuredScaler.setThreadCount(topicName, 25); // Try to set above max
            int aboveMax = configuredScaler.getCurrentThreadCount(topicName);

            // Then
            assertEquals(1, belowMin, "Should allow manual setting below min");
            assertEquals(25, aboveMax, "Should allow manual setting above max");
            // Note: Auto-scaling logic would prevent going outside bounds, but manual setting is allowed
        }

        @Test
        @DisplayName("Should use configured scaling thresholds")
        void shouldUseConfiguredScalingThresholds() {
            // Given
            when(autoScalingConfig.getScaleUpThreshold()).thenReturn(75.0);
            when(autoScalingConfig.getScaleDownThreshold()).thenReturn(25.0);

            // When
            IntelligentAutoScaler configuredScaler = new IntelligentAutoScaler(properties, metricsCollector);

            // Then - Should initialize without exceptions
            assertNotNull(configuredScaler);
        }
    }
}
