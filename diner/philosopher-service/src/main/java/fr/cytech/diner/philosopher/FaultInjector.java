package fr.cytech.diner.philosopher;

import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Component;

/**
 * Fault injection for the resilience tests: response delay, message loss, and "crash"
 * (the node stops answering and sending). Driven by POST /fault. Off by default.
 */
@Component
public class FaultInjector {
    private volatile boolean down;
    private volatile double dropRate;
    private volatile long delayMs;

    public void configure(boolean down, double dropRate, long delayMs) {
        this.down = down; this.dropRate = dropRate; this.delayMs = delayMs;
    }

    public Map<String, Object> state() { return Map.of("down", down, "dropRate", dropRate, "delayMs", delayMs); }

    /** Applies the faults to one message (incoming or outgoing). Throws if the message must be lost. */
    public void apply() {
        if (down || ThreadLocalRandom.current().nextDouble() < dropRate) throw new IllegalStateException("fault injected: message lost");
        if (delayMs > 0) try { Thread.sleep(delayMs); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
