package org.kafka.resiliency.agent;

import org.kafka.resiliency.agent.core.Agent;
import org.kafka.resiliency.agent.core.AgentContext;
import org.kafka.resiliency.agent.core.AgentDecision;
import org.kafka.resiliency.agent.core.AgentEvent;
import org.kafka.resiliency.agent.impl.*;
import org.kafka.resiliency.circuit.KafkaCircuitBreakerManager;
import org.kafka.resiliency.monitoring.KafkaMonitoringService;
import org.kafka.resiliency.multibroker.MultiBrokerConnectionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

/**
 * 🤖 AI Agent Manager for intelligent Kafka event handling
 *
 * Features:
 * - Multi-agent orchestration
 * - Event-driven decision making
 * - Autonomous remediation
 * - Predictive analytics
 * - Context-aware processing
 */
@Service
@ConditionalOnProperty(prefix = "kcr.ai-agent", name = "enabled", havingValue = "true", matchIfMissing = false)
public class AIAgentManager {

    private static final Logger logger = LoggerFactory.getLogger(AIAgentManager.class);

    private final KafkaMonitoringService monitoringService;
    private final KafkaCircuitBreakerManager circuitBreakerManager;
    private final MultiBrokerConnectionManager multiBrokerManager;

    private final Map<String, Agent> agents = new ConcurrentHashMap<>();
    private final ExecutorService agentExecutor = Executors.newFixedThreadPool(5);
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    private final BlockingQueue<AgentEvent> eventQueue = new LinkedBlockingQueue<>();
    private final List<AgentDecision> decisionHistory = new ArrayList<>();

    private volatile boolean running = false;

    public AIAgentManager(KafkaMonitoringService monitoringService,
                         KafkaCircuitBreakerManager circuitBreakerManager,
                         @Autowired(required = false) MultiBrokerConnectionManager multiBrokerManager) {
        this.monitoringService = monitoringService;
        this.circuitBreakerManager = circuitBreakerManager;
        this.multiBrokerManager = multiBrokerManager;
    }

    @PostConstruct
    public void initialize() {
        logger.info("🤖 Initializing AI Agent Manager...");

        // Initialize specialized agents
        initializeAgents();

        // Start event processing
        startEventProcessing();

        // Start periodic analysis
        startPeriodicAnalysis();

        running = true;
        logger.info("🚀 AI Agent Manager started successfully with {} agents", agents.size());
    }

    private void initializeAgents() {
        // Performance Optimization Agent
        agents.put("performance", new PerformanceOptimizationAgent(monitoringService));

        // Circuit Breaker Intelligence Agent
        agents.put("circuit-breaker", new CircuitBreakerIntelligenceAgent(circuitBreakerManager));

        // Multi-Broker Orchestration Agent
        if (multiBrokerManager != null) {
            agents.put("multi-broker", new MultiBrokerOrchestrationAgent(multiBrokerManager));
        }

        // Predictive Analytics Agent
        agents.put("predictive", new PredictiveAnalyticsAgent(monitoringService));

        // Anomaly Detection Agent
        agents.put("anomaly", new AnomalyDetectionAgent());

        // Auto-Remediation Agent
        agents.put("remediation", new AutoRemediationAgent(circuitBreakerManager, multiBrokerManager));

        logger.info("📋 Initialized {} AI agents", agents.size());
    }

    private void startEventProcessing() {
        agentExecutor.submit(() -> {
            while (running) {
                try {
                    AgentEvent event = eventQueue.poll(1, TimeUnit.SECONDS);
                    if (event != null) {
                        processEvent(event);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    logger.error("❌ Error processing agent event", e);
                }
            }
        });
    }

    private void startPeriodicAnalysis() {
        // Run comprehensive analysis every 30 seconds
        scheduler.scheduleAtFixedRate(this::runPeriodicAnalysis, 30, 30, TimeUnit.SECONDS);

        // Run quick health checks every 10 seconds
        scheduler.scheduleAtFixedRate(this::runQuickHealthCheck, 10, 10, TimeUnit.SECONDS);
    }

    /**
     * Submit an event for AI agent processing
     */
    public CompletableFuture<List<AgentDecision>> submitEvent(AgentEvent event) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                eventQueue.offer(event, 5, TimeUnit.SECONDS);
                return processEvent(event);
            } catch (Exception e) {
                logger.error("❌ Failed to submit event: {}", event.getType(), e);
                return Collections.emptyList();
            }
        }, agentExecutor);
    }

    private List<AgentDecision> processEvent(AgentEvent event) {
        logger.debug("🔄 Processing event: {} - {}", event.getType(), event.getDescription());

        List<AgentDecision> decisions = new ArrayList<>();
        AgentContext context = createContext(event);

        // Process event through relevant agents
        for (Agent agent : agents.values()) {
            if (agent.canHandle(event)) {
                try {
                    AgentDecision decision = agent.processEvent(event, context);
                    if (decision != null) {
                        decisions.add(decision);
                        decisionHistory.add(decision);
                    }
                } catch (Exception e) {
                    logger.error("❌ Agent {} failed to process event", agent.getClass().getSimpleName(), e);
                }
            }
        }

        // Execute decisions
        executeDecisions(decisions);

        return decisions;
    }

    private AgentContext createContext(AgentEvent event) {
        AgentContext.Builder builder = AgentContext.builder()
            .timestamp(LocalDateTime.now())
            .eventType(event.getType())
            .monitoringData(getCurrentMonitoringData());

        // Add circuit breaker states
        try {
            builder.circuitBreakerStates(circuitBreakerManager.getAllCircuitBreakers());
        } catch (Exception e) {
            logger.warn("⚠️ Could not retrieve circuit breaker states", e);
        }

        // Add multi-broker information if available
        if (multiBrokerManager != null) {
            try {
                builder.activeBrokers(multiBrokerManager.getActiveBrokerCount())
                       .brokerHealth(multiBrokerManager.getBrokerHealthStatus());
            } catch (Exception e) {
                logger.warn("⚠️ Could not retrieve multi-broker information", e);
            }
        }

        return builder.build();
    }

    private Map<String, Object> getCurrentMonitoringData() {
        Map<String, Object> data = new HashMap<>();
        try {
            data.put("performance", monitoringService.getApplicationPerformance());
            data.put("consumerLag", monitoringService.getConsumerLagData());
            data.put("brokerHealth", monitoringService.getBrokerHealth());
        } catch (Exception e) {
            logger.warn("⚠️ Could not retrieve monitoring data", e);
        }
        return data;
    }

    private void executeDecisions(List<AgentDecision> decisions) {
        for (AgentDecision decision : decisions) {
            try {
                logger.info("🎯 Executing AI decision: {} - {}",
                    decision.getAction(), decision.getDescription());

                decision.execute();

            } catch (Exception e) {
                logger.error("❌ Failed to execute decision: {}", decision.getAction(), e);
            }
        }
    }

    private void runPeriodicAnalysis() {
        try {
            logger.debug("🔍 Running periodic AI analysis...");

            // Create system health event
            AgentEvent healthEvent = AgentEvent.builder()
                .type("SYSTEM_HEALTH_CHECK")
                .description("Periodic system health analysis")
                .severity(AgentEvent.Severity.INFO)
                .build();

            processEvent(healthEvent);

        } catch (Exception e) {
            logger.error("❌ Error in periodic analysis", e);
        }
    }

    private void runQuickHealthCheck() {
        try {
            // Quick anomaly detection
            AgentEvent anomalyCheck = AgentEvent.builder()
                .type("ANOMALY_DETECTION")
                .description("Quick anomaly detection scan")
                .severity(AgentEvent.Severity.LOW)
                .build();

            eventQueue.offer(anomalyCheck, 1, TimeUnit.SECONDS);

        } catch (Exception e) {
            logger.error("❌ Error in quick health check", e);
        }
    }

    /**
     * Get agent statistics and status
     */
    public Map<String, Object> getAgentStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("running", running);
        status.put("agentCount", agents.size());
        status.put("queueSize", eventQueue.size());
        status.put("decisionHistory", decisionHistory.size());

        Map<String, String> agentStates = new HashMap<>();
        agents.forEach((name, agent) ->
            agentStates.put(name, agent.isHealthy() ? "HEALTHY" : "UNHEALTHY"));
        status.put("agentStates", agentStates);

        return status;
    }

    /**
     * Get recent decisions made by agents
     */
    public List<AgentDecision> getRecentDecisions(int limit) {
        return decisionHistory.stream()
            .skip(Math.max(0, decisionHistory.size() - limit))
            .collect(Collectors.toList());
    }

    /**
     * Manually trigger agent analysis for specific scenario
     */
    public void triggerAnalysis(String eventType, String description) {
        AgentEvent event = AgentEvent.builder()
            .type(eventType)
            .description(description)
            .severity(AgentEvent.Severity.MEDIUM)
            .build();

        submitEvent(event);
    }

    @PreDestroy
    public void shutdown() {
        logger.info("🛑 Shutting down AI Agent Manager...");
        running = false;

        agentExecutor.shutdown();
        scheduler.shutdown();

        try {
            if (!agentExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                agentExecutor.shutdownNow();
            }
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        logger.info("✅ AI Agent Manager shutdown complete");
    }
}
