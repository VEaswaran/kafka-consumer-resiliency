package org.kafka.resiliency.observability;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;

/**
 * No-operation implementation of Span for when tracing is not available.
 * This implementation follows the singleton pattern to minimize object creation overhead.
 */
public class NoOpSpan implements Span {

    private static final NoOpSpan INSTANCE = new NoOpSpan();
    private static final NoOpTraceContext TRACE_CONTEXT = new NoOpTraceContext();

    /**
     * Private constructor to enforce singleton pattern
     */
    public NoOpSpan() {
    }

    /**
     * Returns the singleton instance of NoOpSpan
     * @return the singleton NoOpSpan instance
     */
    public static NoOpSpan getInstance() {
        return INSTANCE;
    }

    @Override
    public Span name(String name) {
        // Null-safe: ignore null names in no-op implementation
        return this;
    }

    @Override
    public Span tag(String key, String value) {
        // Null-safe: ignore null keys/values in no-op implementation
        return this;
    }

    @Override
    public Span event(String value) {
        // Null-safe: ignore null events in no-op implementation
        return this;
    }

    @Override
    public Span event(String value, long time, java.util.concurrent.TimeUnit timeUnit) {
        // Null-safe: ignore null timeUnit in no-op implementation
        return this;
    }

    @Override
    public Span start() {
        return this;
    }

    @Override
    public void end() {
        // No-op
    }

    @Override
    public void end(long time, java.util.concurrent.TimeUnit timeUnit) {
        // No-op - null-safe for timeUnit
    }

    @Override
    public void abandon() {
        // No-op
    }

    @Override
    public Span error(Throwable throwable) {
        // No-op - null-safe for throwable, return this for chaining
        return this;
    }

    @Override
    public boolean isNoop() {
        return true;
    }

    @Override
    public TraceContext context() {
        return TRACE_CONTEXT;
    }

    @Override
    public Span remoteServiceName(String remoteServiceName) {
        // Null-safe: ignore null service names in no-op implementation
        return this;
    }

    @Override
    public Span remoteIpAndPort(String ip, int port) {
        // Null-safe: ignore null IP addresses in no-op implementation
        return this;
    }

    /**
     * No-operation implementation of TraceContext.
     * Uses singleton pattern for memory efficiency.
     */
    private static class NoOpTraceContext implements TraceContext {

        @Override
        public String traceId() {
            return "noop";
        }

        @Override
        public String spanId() {
            return "noop";
        }

        @Override
        public String parentId() {
            return null;
        }

        @Override
        public Boolean sampled() {
            return false;
        }
    }
}
