package fr.cytech.diner.philosopher;

/**
 * Naive implementation.
 * "Ask if the fork is free; if yes, ask for it. Then do the same for the second fork."
 * Flaws (see SupervisorStrategiesTest):
 *  - circular wait: everybody holds its first fork and polls the second one forever -> DEADLOCK;
 *  - the check and the take are 2 requests: two philosophers can both be told "free";
 *  - no fairness.
 */
public class NaiveSupervisorAccess implements ForkAccess {
    /** Thrown by the test configuration when polling is bounded (production polls forever). */
    public static class GaveUp extends RuntimeException {
        public GaveUp(int fork) { super("gave up waiting for fork " + fork); }
    }

    private final SupervisorClient supervisor;
    private final int id;
    private final Runnable betweenForks;
    private final long pollMs;
    private final int maxPolls;

    public NaiveSupervisorAccess(SupervisorClient supervisor, int id, Runnable betweenForks, long pollMs, int maxPolls) {
        this.supervisor = supervisor; this.id = id; this.betweenForks = betweenForks; this.pollMs = pollMs; this.maxPolls = maxPolls;
    }

    @Override public void acquire(int first, int second) throws InterruptedException {
        takeOne(first);
        betweenForks.run();           // widens the window in which the others take THEIR first fork
        takeOne(second);              // still holding 'first' while waiting: hold-and-wait
    }

    private void takeOne(int fork) throws InterruptedException {
        for (int attempt = 0; attempt < maxPolls; attempt++) {
            if (supervisor.isFree(fork) && supervisor.take(fork, id)) return;
            if (pollMs > 0) Thread.sleep(pollMs);
        }
        throw new GaveUp(fork);
    }

    @Override public void release(int first, int second) {
        supervisor.release(first, id);
        supervisor.release(second, id);
    }
}
