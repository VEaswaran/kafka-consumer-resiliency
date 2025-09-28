package org.kafka.resiliency.autoscale;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration test for IntelligentAutoScaler demonstrating real-world scaling scenarios
 * This test focuses on the auto-scaler behavior without requiring full Spring context
 */
class IntelligentAutoScalerIntegrationTest {

    private IntelligentAutoScaler autoScaler;
    private KafkaMetricsCollector metricsCollector;
    private KafkaResiliencyProperties properties;

    @BeforeEach
    void setUp() {
        // Create real components for integration testing
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        metricsCollector = new KafkaMetricsCollector(meterRegistry);

        // Configure properties programmatically (no need for Spring property injection)
        properties = createTestProperties();

        autoScaler = new IntelligentAutoScaler(properties, metricsCollector);
    }

    private KafkaResiliencyProperties createTestProperties() {
        KafkaResiliencyProperties props = new KafkaResiliencyProperties();
        props.getAutoScaling().setEnabled(true);
        props.getAutoScaling().setMinThreads(2);
        props.getAutoScaling().setMaxThreads(10);
        props.getAutoScaling().setScaleUpThreshold(70.0);
        props.getAutoScaling().setScaleDownThreshold(30.0);
        props.getAutoScaling().setScaleUpCooldown(Duration.ofSeconds(30));
        props.getAutoScaling().setScaleDownCooldown(Duration.ofSeconds(60));
        props.getConsumer().setConcurrency(5);
        return props;
    }

    @Test
    @DisplayName("Integration Test: Complete Scaling Lifecycle")
    void testCompleteScalingLifecycle() throws InterruptedException {
        String topicName = "integration-test-topic";

        // Phase 1: Normal Load - Should maintain default threads
        System.out.println("=== Phase 1: Normal Load ===");
        simulateNormalLoad(topicName, 5);
        int normalThreads = autoScaler.getCurrentThreadCount(topicName);
        System.out.printf("Thread count after normal load: %d%n", normalThreads);
        assertEquals(5, normalThreads, "Should maintain default thread count under normal load");

        // Phase 2: High Load - Should trigger scale-up conditions
        System.out.println("\n=== Phase 2: High Load (Scale-Up Conditions) ===");
        simulateHighLoad(topicName, 10);
        int highLoadThreads = autoScaler.getCurrentThreadCount(topicName);
        System.out.printf("Thread count after high load: %d%n", highLoadThreads);

        // Phase 3: Very High Load - Multiple scale-up triggers
        System.out.println("\n=== Phase 3: Very High Load (Multiple Triggers) ===");
        simulateVeryHighLoad(topicName, 10);
        int veryHighLoadThreads = autoScaler.getCurrentThreadCount(topicName);
        System.out.printf("Thread count after very high load: %d%n", veryHighLoadThreads);

        // Phase 4: Load Reduction - Should eventually scale down
        System.out.println("\n=== Phase 4: Load Reduction (Scale-Down Conditions) ===");
        simulateLowLoad(topicName, 10);
        int lowLoadThreads = autoScaler.getCurrentThreadCount(topicName);
        System.out.printf("Thread count after load reduction: %d%n", lowLoadThreads);

        // Validate that the auto-scaler recorded metrics appropriately
        assertTrue(normalThreads >= properties.getAutoScaling().getMinThreads(),
            "Should not go below minimum threads");
        assertTrue(veryHighLoadThreads <= properties.getAutoScaling().getMaxThreads(),
            "Should not exceed maximum threads");
    }

    @Test
    @DisplayName("Integration Test: Multiple Topics Concurrent Scaling")
    void testMultipleTopicsConcurrentScaling() throws InterruptedException {
        String highLoadTopic = "high-load-topic";
        String lowLoadTopic = "low-load-topic";
        String normalTopic = "normal-topic";

        System.out.println("=== Testing Multiple Topics Concurrent Scaling ===");

        // Simulate different load patterns concurrently
        CountDownLatch latch = new CountDownLatch(3);

        // High load topic
        new Thread(() -> {
            try {
                try {
                    simulateHighLoad(highLoadTopic, 8);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                System.out.printf("High load topic (%s) final threads: %d%n",
                    highLoadTopic, autoScaler.getCurrentThreadCount(highLoadTopic));
            } finally {
                latch.countDown();
            }
        }).start();

        // Low load topic
        new Thread(() -> {
            try {
                autoScaler.setThreadCount(lowLoadTopic, 8); // Start high
                simulateLowLoad(lowLoadTopic, 8);
                System.out.printf("Low load topic (%s) final threads: %d%n",
                    lowLoadTopic, autoScaler.getCurrentThreadCount(lowLoadTopic));
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            } finally {
                latch.countDown();
            }
        }).start();

        // Normal load topic
        new Thread(() -> {
            try {
                simulateNormalLoad(normalTopic, 8);
                System.out.printf("Normal load topic (%s) final threads: %d%n",
                    normalTopic, autoScaler.getCurrentThreadCount(normalTopic));
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            } finally {
                latch.countDown();
            }
        }).start();

        // Wait for all simulations to complete
        assertTrue(latch.await(30, TimeUnit.SECONDS), "All load simulations should complete");

        // Verify topics are handled independently
        int highLoadThreads = autoScaler.getCurrentThreadCount(highLoadTopic);
        int lowLoadThreads = autoScaler.getCurrentThreadCount(lowLoadTopic);
        int normalThreads = autoScaler.getCurrentThreadCount(normalTopic);

        assertNotEquals(highLoadThreads, lowLoadThreads,
            "High load and low load topics should have different thread counts");

        System.out.println("\n=== Final Thread Counts ===");
        System.out.printf("High Load Topic: %d threads%n", highLoadThreads);
        System.out.printf("Low Load Topic: %d threads%n", lowLoadThreads);
        System.out.printf("Normal Topic: %d threads%n", normalThreads);
    }

    private void simulateNormalLoad(String topicName, int iterations) throws InterruptedException {
        System.out.printf("Simulating normal load for topic: %s%n", topicName);
        for (int i = 0; i < iterations; i++) {
            autoScaler.recordProcessingMetrics(
                topicName,
                100L,        // 100ms processing time
                15,          // moderate queue size
                0.55,        // 55% CPU utilization
                200L         // moderate lag
            );
            Thread.sleep(100);
        }
    }

    private void simulateHighLoad(String topicName, int iterations) throws InterruptedException {
        System.out.printf("Simulating high load for topic: %s%n", topicName);
        for (int i = 0; i < iterations; i++) {
            autoScaler.recordProcessingMetrics(
                topicName,
                300L,        // 300ms processing time
                80,          // high queue size
                0.75,        // 75% CPU utilization (above scale-up threshold)
                800L         // high lag
            );
            Thread.sleep(100);
        }
    }

    private void simulateVeryHighLoad(String topicName, int iterations) throws InterruptedException {
        System.out.printf("Simulating very high load for topic: %s%n", topicName);
        for (int i = 0; i < iterations; i++) {
            autoScaler.recordProcessingMetrics(
                topicName,
                1500L,       // 1.5s processing time (very slow)
                150,         // very high queue size
                0.90,        // 90% CPU utilization
                1800L        // very high lag
            );
            Thread.sleep(100);
        }
    }

    private void simulateLowLoad(String topicName, int iterations) throws InterruptedException {
        System.out.printf("Simulating low load for topic: %s%n", topicName);
        for (int i = 0; i < iterations; i++) {
            autoScaler.recordProcessingMetrics(
                topicName,
                50L,         // 50ms processing time
                5,           // low queue size
                0.25,        // 25% CPU utilization (below scale-down threshold)
                50L          // low lag
            );
            Thread.sleep(100);
        }
    }
}
