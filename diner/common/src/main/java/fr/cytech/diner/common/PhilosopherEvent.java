package fr.cytech.diner.common;

import java.util.List;

/**
 * One event emitted by a philosopher.
 *
 * @param philosopherId id of the emitter
 * @param type          HUNGRY / EATING / DONE
 * @param clock         local logical clock of the emitter (Lamport), strictly increasing per philosopher
 * @param forks         forks involved (the two forks the philosopher needs); lets the monitor check mutual exclusion
 * @param wallTimeMs    physical time at emission, for display only (never used to order events)
 * @param bootId        identifies one run of the philosopher process: the clock restarts at 1 when this changes
 */
public record PhilosopherEvent(int philosopherId, EventType type, long clock, List<Integer> forks, long wallTimeMs, long bootId) { }
