package fr.cytech.diner.monitor;

import fr.cytech.diner.common.PhilosopherEvent;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Kafka entry point of the monitor (monitor.kafka.enabled=true). Same store as the HTTP entry point. */
@Component
@ConditionalOnProperty(name = "monitor.kafka.enabled", havingValue = "true")
public class KafkaEventListener {
    private final MonitorStore store;

    public KafkaEventListener(MonitorStore store) { this.store = store; }

    @KafkaListener(topics = "philosopher-events", groupId = "monitor")
    public void on(PhilosopherEvent e) { store.accept(e); }
}
