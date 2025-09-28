package org.kafka.resiliency.web;

import org.kafka.resiliency.agent.AIAgentManager;
import org.kafka.resiliency.agent.core.AgentDecision;
import org.kafka.resiliency.monitoring.KafkaMonitoringService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * Web controller for Kafka monitoring dashboard with AI Agent integration
 */
@Controller
public class KafkaMonitoringController {

    @Autowired
    private KafkaMonitoringService monitoringService;

    @Autowired(required = false)
    private AIAgentManager aiAgentManager;

    /**
     * Main dashboard page
     */
    @GetMapping("/")
    public String dashboard(Model model) {
        // Add initial data to the model
        model.addAttribute("performance", monitoringService.getApplicationPerformance());
        model.addAttribute("consumerLags", monitoringService.getConsumerLagData());
        model.addAttribute("circuitBreakers", monitoringService.getCircuitBreakerStatus());
        model.addAttribute("brokers", monitoringService.getBrokerHealth());

        // Add AI agent data if available
        if (aiAgentManager != null) {
            model.addAttribute("aiAgentStatus", aiAgentManager.getAgentStatus());
            model.addAttribute("recentDecisions", aiAgentManager.getRecentDecisions(10));
        }

        return "dashboard";
    }

    /**
     * API endpoint for real-time performance data
     */
    @GetMapping("/api/performance")
    @ResponseBody
    public KafkaMonitoringService.ApplicationPerformanceData getPerformanceData() {
        return monitoringService.getApplicationPerformance();
    }

    /**
     * API endpoint for consumer lag data
     */
    @GetMapping("/api/consumer-lag")
    @ResponseBody
    public java.util.List<KafkaMonitoringService.ConsumerLagData> getConsumerLagData() {
        return monitoringService.getConsumerLagData();
    }

    /**
     * API endpoint for circuit breaker status
     */
    @GetMapping("/api/circuit-breakers")
    @ResponseBody
    public java.util.List<KafkaMonitoringService.CircuitBreakerData> getCircuitBreakerStatus() {
        return monitoringService.getCircuitBreakerStatus();
    }

    /**
     * API endpoint for broker health
     */
    @GetMapping("/api/broker-health")
    @ResponseBody
    public java.util.List<KafkaMonitoringService.BrokerHealthData> getBrokerHealth() {
        return monitoringService.getBrokerHealth();
    }

    /**
     * API endpoint for multi-broker status
     */
    @GetMapping("/api/multi-broker-status")
    @ResponseBody
    public KafkaMonitoringService.MultiBrokerStatus getMultiBrokerStatus() {
        return monitoringService.getMultiBrokerStatus();
    }

    /**
     * API endpoint for outage incidents
     */
    @GetMapping("/api/outage-incidents")
    @ResponseBody
    public java.util.List<KafkaMonitoringService.OutageIncidentData> getOutageIncidents() {
        return monitoringService.getOutageIncidents();
    }

    /**
     * API endpoint for broker outage states
     */
    @GetMapping("/api/broker-outage-states")
    @ResponseBody
    public java.util.Map<String, KafkaMonitoringService.BrokerOutageStateData> getBrokerOutageStates() {
        return monitoringService.getBrokerOutageStates();
    }

    /**
     * API endpoint for failover events
     */
    @GetMapping("/api/failover-events")
    @ResponseBody
    public java.util.List<KafkaMonitoringService.FailoverEventData> getFailoverEvents() {
        return monitoringService.getRecentFailoverEvents();
    }

    // ===== AI AGENT ENDPOINTS =====

    /**
     * 🤖 API endpoint for AI agent status and health
     */
    @GetMapping("/api/ai-agents/status")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getAIAgentStatus() {
        if (aiAgentManager == null) {
            return ResponseEntity.ok(Map.of("enabled", false, "message", "AI agents are not enabled"));
        }
        return ResponseEntity.ok(aiAgentManager.getAgentStatus());
    }

    /**
     * 🎯 API endpoint for recent AI agent decisions
     */
    @GetMapping("/api/ai-agents/decisions")
    @ResponseBody
    public ResponseEntity<List<AgentDecision>> getRecentDecisions(
            @RequestParam(defaultValue = "20") int limit) {
        if (aiAgentManager == null) {
            return ResponseEntity.ok(List.of());
        }
        return ResponseEntity.ok(aiAgentManager.getRecentDecisions(limit));
    }

    /**
     * ⚡ API endpoint to trigger AI agent analysis manually
     */
    @PostMapping("/api/ai-agents/trigger")
    @ResponseBody
    public ResponseEntity<String> triggerAIAnalysis(
            @RequestParam String eventType,
            @RequestParam(required = false, defaultValue = "Manual trigger") String description) {
        if (aiAgentManager == null) {
            return ResponseEntity.badRequest().body("AI agents are not enabled");
        }

        try {
            aiAgentManager.triggerAnalysis(eventType, description);
            return ResponseEntity.ok("AI analysis triggered successfully for event: " + eventType);
        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                .body("Failed to trigger AI analysis: " + e.getMessage());
        }
    }

    /**
     * 🔧 API endpoint for AI agent configuration
     */
    @GetMapping("/api/ai-agents/config")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> getAIAgentConfiguration() {
        if (aiAgentManager == null) {
            return ResponseEntity.ok(Map.of("enabled", false));
        }

        Map<String, Object> config = Map.of(
            "enabled", true,
            "agentStatus", aiAgentManager.getAgentStatus(),
            "availableEventTypes", List.of(
                "SYSTEM_HEALTH_CHECK",
                "HIGH_CONSUMER_LAG",
                "LOW_THROUGHPUT",
                "BROKER_FAILURE",
                "CIRCUIT_BREAKER_OPEN",
                "ANOMALY_DETECTION",
                "PERFORMANCE_DEGRADATION",
                "PREDICTIVE_ANALYSIS"
            )
        );

        return ResponseEntity.ok(config);
    }
}
