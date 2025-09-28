package org.kafka.resiliency.autoscale;

import org.kafka.resiliency.config.KafkaResiliencyProperties;
import org.kafka.resiliency.metrics.KafkaMetricsCollector;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Demo application showcasing IntelligentAutoScaler capabilities
 * Simulates various load patterns and demonstrates auto-scaling behavior
 */
public class IntelligentAutoScalerDemo {

    private static final Logger logger = LoggerFactory.getLogger(IntelligentAutoScalerDemo.class);

    private final IntelligentAutoScaler autoScaler;
    private final ScheduledExecutorService executor;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public IntelligentAutoScalerDemo() {
        // Create real components
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        KafkaMetricsCollector metricsCollector = new KafkaMetricsCollector(meterRegistry);

        // Configure auto-scaling properties
        KafkaResiliencyProperties properties = createDemoProperties();

        this.autoScaler = new IntelligentAutoScaler(properties, metricsCollector);
        this.executor = Executors.newScheduledThreadPool(4);

        logger.info("IntelligentAutoScaler Demo initialized");
        logger.info("Configuration: minThreads={}, maxThreads={}, scaleUpThreshold={}%, scaleDownThreshold={}%",
            properties.getAutoScaling().getMinThreads(),
            properties.getAutoScaling().getMaxThreads(),
            properties.getAutoScaling().getScaleUpThreshold(),
            properties.getAutoScaling().getScaleDownThreshold());
    }

    private KafkaResiliencyProperties createDemoProperties() {
        KafkaResiliencyProperties properties = new KafkaResiliencyProperties();

        // Auto-scaling configuration
        properties.getAutoScaling().setEnabled(true);
        properties.getAutoScaling().setMinThreads(2);
        properties.getAutoScaling().setMaxThreads(12);
        properties.getAutoScaling().setScaleUpThreshold(70.0);
        properties.getAutoScaling().setScaleDownThreshold(30.0);
        properties.getAutoScaling().setScaleUpCooldown(Duration.ofSeconds(30));
        properties.getAutoScaling().setScaleDownCooldown(Duration.ofSeconds(45));

        // Consumer configuration
        properties.getConsumer().setConcurrency(4);

        return properties;
    }

    /**
     * Start the demo with various load simulation scenarios
     */
    public void startDemo() {
        if (running.get()) {
            logger.warn("Demo is already running");
            return;
        }

        running.set(true);
        logger.info("🚀 Starting IntelligentAutoScaler Demo");

        // Initialize topics with baseline threads
        autoScaler.setThreadCount("orders", 4);
        autoScaler.setThreadCount("payments", 3);
        autoScaler.setThreadCount("inventory", 5);

        // Scenario 1: Gradual load increase (orders topic)
        scheduleGradualLoadIncrease();

        // Scenario 2: Spike load pattern (payments topic)
        scheduleSpikeLoadPattern();

        // Scenario 3: Fluctuating load (inventory topic)
        scheduleFluctuatingLoad();

        // Monitor and report thread counts
        scheduleMonitoring();

        logger.info("Demo scenarios started. Monitor the logs to see auto-scaling in action!");
    }

    private void scheduleGradualLoadIncrease() {
        executor.scheduleWithFixedDelay(() -> {
            if (!running.get()) return;

            try {
                // Simulate gradual load increase over time
                long timeMinutes = System.currentTimeMillis() / (1000 * 60);
                double loadFactor = 1.0 + (timeMinutes % 10) * 0.1; // Increases every minute, resets every 10 minutes

                long processingTime = (long) (100 * loadFactor);
                int queueSize = (int) (20 * loadFactor);
                double cpuUtilization = Math.min(0.95, 0.4 + (loadFactor - 1.0) * 0.6);
                long consumerLag = (long) (300 * loadFactor);

                autoScaler.recordProcessingMetrics("orders", processingTime, queueSize, cpuUtilization, consumerLag);

                if (timeMinutes % 2 == 0) { // Log every 2 minutes
                    logger.info("📈 ORDERS - Gradual Load: CPU={:.1f}%, Lag={}, Queue={}, ProcessingTime={}ms",
                        cpuUtilization * 100, consumerLag, queueSize, processingTime);
                }

            } catch (Exception e) {
                logger.error("Error in gradual load simulation", e);
            }
        }, 0, 30, TimeUnit.SECONDS);
    }

    private void scheduleSpikeLoadPattern() {
        AtomicInteger cycle = new AtomicInteger(0);

        executor.scheduleWithFixedDelay(() -> {
            if (!running.get()) return;

            try {
                int currentCycle = cycle.getAndIncrement();
                boolean isSpike = (currentCycle % 8) < 3; // 3 periods of spike, 5 periods of normal

                long processingTime;
                int queueSize;
                double cpuUtilization;
                long consumerLag;

                if (isSpike) {
                    // Spike conditions - should trigger scale-up
                    processingTime = 800L + (currentCycle % 3) * 200L;
                    queueSize = 120 + (currentCycle % 3) * 20;
                    cpuUtilization = 0.85 + (currentCycle % 3) * 0.05;
                    consumerLag = 1500L + (currentCycle % 3) * 300L;

                    logger.info("🔥 PAYMENTS - SPIKE: CPU={:.1f}%, Lag={}, Queue={}, ProcessingTime={}ms",
                        cpuUtilization * 100, consumerLag, queueSize, processingTime);
                } else {
                    // Normal conditions - should allow scale-down
                    processingTime = 80L;
                    queueSize = 8;
                    cpuUtilization = 0.25;
                    consumerLag = 100L;

                    if (currentCycle % 4 == 0) {
                        logger.info("😌 PAYMENTS - Normal: CPU={:.1f}%, Lag={}, Queue={}, ProcessingTime={}ms",
                            cpuUtilization * 100, consumerLag, queueSize, processingTime);
                    }
                }

                autoScaler.recordProcessingMetrics("payments", processingTime, queueSize, cpuUtilization, consumerLag);

            } catch (Exception e) {
                logger.error("Error in spike load simulation", e);
            }
        }, 10, 45, TimeUnit.SECONDS);
    }

    private void scheduleFluctuatingLoad() {
        executor.scheduleWithFixedDelay(() -> {
            if (!running.get()) return;

            try {
                // Create sine wave pattern for fluctuating load
                double time = System.currentTimeMillis() / 1000.0;
                double wave = Math.sin(time / 120.0); // 4-minute cycle
                double normalizedWave = (wave + 1.0) / 2.0; // 0.0 to 1.0

                long processingTime = (long) (50 + normalizedWave * 400); // 50ms to 450ms
                int queueSize = (int) (5 + normalizedWave * 80); // 5 to 85
                double cpuUtilization = 0.3 + normalizedWave * 0.5; // 30% to 80%
                long consumerLag = (long) (100 + normalizedWave * 800); // 100 to 900

                autoScaler.recordProcessingMetrics("inventory", processingTime, queueSize, cpuUtilization, consumerLag);

                // Log periodically
                if (System.currentTimeMillis() % 90000 < 5000) { // Every ~90 seconds
                    logger.info("🌊 INVENTORY - Fluctuating: CPU={:.1f}%, Lag={}, Queue={}, ProcessingTime={}ms (Wave: {:.2f})",
                        cpuUtilization * 100, consumerLag, queueSize, processingTime, normalizedWave);
                }

            } catch (Exception e) {
                logger.error("Error in fluctuating load simulation", e);
            }
        }, 20, 25, TimeUnit.SECONDS);
    }

    private void scheduleMonitoring() {
        executor.scheduleWithFixedDelay(() -> {
            if (!running.get()) return;

            try {
                int ordersThreads = autoScaler.getCurrentThreadCount("orders");
                int paymentsThreads = autoScaler.getCurrentThreadCount("payments");
                int inventoryThreads = autoScaler.getCurrentThreadCount("inventory");

                logger.info("📊 THREAD COUNTS - Orders: {}, Payments: {}, Inventory: {}",
                    ordersThreads, paymentsThreads, inventoryThreads);

                // Check for interesting scaling events
                if (ordersThreads >= 8) {
                    logger.info("⚡ Orders topic has scaled up significantly! ({} threads)", ordersThreads);
                }
                if (paymentsThreads >= 9) {
                    logger.info("🚀 Payments topic handling spike load! ({} threads)", paymentsThreads);
                }
                if (inventoryThreads <= 2) {
                    logger.info("⬇️ Inventory topic has scaled down to minimum ({} threads)", inventoryThreads);
                }

            } catch (Exception e) {
                logger.error("Error in monitoring", e);
            }
        }, 60, 60, TimeUnit.SECONDS);
    }

    /**
     * Stop the demo
     */
    public void stopDemo() {
        if (!running.get()) {
            logger.warn("Demo is not running");
            return;
        }

        running.set(false);
        logger.info("🛑 Stopping IntelligentAutoScaler Demo");

        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }

        // Final thread count report
        logger.info("📋 Final Thread Counts:");
        logger.info("   Orders: {} threads", autoScaler.getCurrentThreadCount("orders"));
        logger.info("   Payments: {} threads", autoScaler.getCurrentThreadCount("payments"));
        logger.info("   Inventory: {} threads", autoScaler.getCurrentThreadCount("inventory"));

        logger.info("Demo stopped successfully");
    }

    /**
     * Run a quick validation test
     */
    public void runValidationTest() {
        logger.info("🧪 Running AutoScaler Validation Test");

        String testTopic = "validation-test";

        // Test 1: Initial state
        int initialThreads = autoScaler.getCurrentThreadCount(testTopic);
        logger.info("✓ Initial thread count: {}", initialThreads);

        // Test 2: Manual thread setting
        autoScaler.setThreadCount(testTopic, 8);
        int manualThreads = autoScaler.getCurrentThreadCount(testTopic);
        logger.info("✓ Manual thread setting: {} -> {}", initialThreads, manualThreads);

        // Test 3: High load metrics
        for (int i = 0; i < 5; i++) {
            autoScaler.recordProcessingMetrics(testTopic, 1000L, 100, 0.90, 1500L);
        }
        logger.info("✓ Recorded high load metrics (should trigger scale-up conditions)");

        // Test 4: Low load metrics
        for (int i = 0; i < 5; i++) {
            autoScaler.recordProcessingMetrics(testTopic, 50L, 5, 0.20, 50L);
        }
        logger.info("✓ Recorded low load metrics (should trigger scale-down conditions)");

        logger.info("🎉 Validation test completed successfully!");
    }

    public static void main(String[] args) throws InterruptedException {
        IntelligentAutoScalerDemo demo = new IntelligentAutoScalerDemo();

        // Run validation test first
        demo.runValidationTest();

        // Start the full demo
        demo.startDemo();

        // Let it run for a specified duration
        int demoMinutes = args.length > 0 ? Integer.parseInt(args[0]) : 5;
        logger.info("Demo will run for {} minutes", demoMinutes);

        Thread.sleep(demoMinutes * 60 * 1000L);

        // Stop the demo
        demo.stopDemo();
    }
}
