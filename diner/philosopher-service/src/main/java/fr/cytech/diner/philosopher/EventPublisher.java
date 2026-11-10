package fr.cytech.diner.philosopher;

import fr.cytech.diner.common.PhilosopherEvent;

/** Sends events to the monitor. Must never throw and never block the protocol for long. */
public interface EventPublisher {
    void publish(PhilosopherEvent event);
}
