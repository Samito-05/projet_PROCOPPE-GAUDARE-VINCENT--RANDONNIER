package fr.cytech.diner.philosopher;

import java.util.concurrent.ThreadLocalRandom;

/**
 * ONE request "give me both forks", executed atomically by the supervisor under a lock.
 * No hold-and-wait any more (we never keep one fork while waiting for the other) -> no deadlock.
 * Starvation is still possible: the supervisor does not queue requests.
 */
public class LockedSupervisorAccess implements ForkAccess {
    private final SupervisorClient supervisor;
    private final int id;
    private final long retryMs;

    public LockedSupervisorAccess(SupervisorClient supervisor, int id, long retryMs) {
        this.supervisor = supervisor; this.id = id; this.retryMs = retryMs;
    }

    @Override public void acquire(int first, int second) throws InterruptedException {
        while (!supervisor.takeBoth(first, second, id)) {
            // random back-off: avoids that all refused philosophers retry at the same instant
            Thread.sleep(retryMs / 2 + ThreadLocalRandom.current().nextLong(retryMs + 1));
        }
    }

    @Override public void release(int first, int second) {
        supervisor.release(first, id);
        supervisor.release(second, id);
    }
}
