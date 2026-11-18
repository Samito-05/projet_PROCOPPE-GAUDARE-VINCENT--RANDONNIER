package fr.cytech.diner.philosopher;

import fr.cytech.diner.common.PhilosopherEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Events go to the Kafka topic {@value #TOPIC}. The KEY is the philosopher id: Kafka keeps the order of the
 * messages of one key (same partition), which is exactly the ordering guarantee the local logical clocks need.
 * send() is asynchronous: a slow or dead broker never blocks the philosopher.
 */
public class KafkaEventPublisher implements EventPublisher {
    public static final String TOPIC = "philosopher-events";
    private static final Logger log = LoggerFactory.getLogger(KafkaEventPublisher.class);
    private final KafkaTemplate<String, PhilosopherEvent> kafka;

    public KafkaEventPublisher(KafkaTemplate<String, PhilosopherEvent> kafka) { this.kafka = kafka; }

    @Override public void publish(PhilosopherEvent e) {
        try {
            kafka.send(TOPIC, String.valueOf(e.philosopherId()), e).whenComplete((r, ex) -> {
                if (ex != null) log.warn("kafka send failed, event dropped: {} {}", e.type(), ex.toString());
            });
        } catch (RuntimeException ex) { log.warn("kafka unavailable, event dropped: {}", ex.toString()); }
    }
}
