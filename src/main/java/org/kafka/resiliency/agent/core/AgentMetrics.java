package org.kafka.resiliency.agent.core;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 📈 Metrics and statistics for AI agent performance
 */
public class AgentMetrics {
    private final AtomicLong eventsProcessed = new AtomicLong(0);
    private final AtomicLong decisionsGenerated = new AtomicLong(0);
    private final AtomicLong successfulActions = new AtomicLong(0);
    private final AtomicLong failedActions = new AtomicLong(0);
    private LocalDateTime lastActivity;
    private double averageConfidence = 0.0;
    private long averageProcessingTime = 0L;

    public long getEventsProcessed() { return eventsProcessed.get(); }
    public long getDecisionsGenerated() { return decisionsGenerated.get(); }
    public long getSuccessfulActions() { return successfulActions.get(); }
    public long getFailedActions() { return failedActions.get(); }
    public LocalDateTime getLastActivity() { return lastActivity; }
    public double getAverageConfidence() { return averageConfidence; }
    public long getAverageProcessingTime() { return averageProcessingTime; }

    public void recordEventProcessed() {
        eventsProcessed.incrementAndGet();
        lastActivity = LocalDateTime.now();
    }

    public void recordDecisionGenerated() {
        decisionsGenerated.incrementAndGet();
    }

    public void recordSuccessfulAction() {
        successfulActions.incrementAndGet();
    }

    public void recordFailedAction() {
        failedActions.incrementAndGet();
    }

    public void updateAverageConfidence(double confidence) {
        this.averageConfidence = (averageConfidence + confidence) / 2.0;
    }

    public void updateProcessingTime(long processingTime) {
        this.averageProcessingTime = (averageProcessingTime + processingTime) / 2;
    }

    public double getSuccessRate() {
        long total = successfulActions.get() + failedActions.get();
        return total > 0 ? (double) successfulActions.get() / total : 1.0;
    }
}
