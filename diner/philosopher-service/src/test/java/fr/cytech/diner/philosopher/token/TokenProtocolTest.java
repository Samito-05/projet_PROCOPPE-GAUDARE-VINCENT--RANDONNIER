package fr.cytech.diner.philosopher.token;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Sections 3.3 and 4 (items 3 and 4): concurrency and resilience tests of the token protocol. */
class TokenProtocolTest {
    private TestNetwork net;
    private ExecutorService pool;

    @AfterEach
    void tearDown() { if (net != null) net.close(); if (pool != null) pool.shutdownNow(); }

    /** Every philosopher i eats {@code meals} times with forks {@code pairs[i]}; returns the number of mutual-exclusion violations. */
    private int dine(int n, int[][] pairs, int meals, long timeoutSec) throws Exception {
        AtomicInteger[] users = new AtomicInteger[n];
        for (int i = 0; i < n; i++) users[i] = new AtomicInteger();
        AtomicInteger violations = new AtomicInteger(), tokenViolations = new AtomicInteger();
        pool = Executors.newFixedThreadPool(n);
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            int id = i; int a = pairs[i][0], b = pairs[i][1];
            fs.add(pool.submit(() -> {
                for (int m = 0; m < meals; m++) {
                    net.nodes[id].acquire(a, b);
                    // critical section: the forks are ours; nobody else may use them now
                    if (users[a].incrementAndGet() > 1 || users[b].incrementAndGet() > 1) violations.incrementAndGet();
                    if (net.holders(a) > 1 || net.holders(b) > 1) tokenViolations.incrementAndGet(); // two usable tokens = bug
                    Thread.sleep(0, 200_000);
                    users[a].decrementAndGet(); users[b].decrementAndGet();
                    net.nodes[id].release(a, b);
                }
                return null;
            }));
        }
        for (Future<?> f : fs) f.get(timeoutSec, TimeUnit.SECONDS); // a deadlock would end in TimeoutException
        return violations.get() + tokenViolations.get();
    }

    private static int[][] ring(int n) {
        int[][] p = new int[n][];
        for (int i = 0; i < n; i++) p[i] = new int[] {i, (i + 1) % n};
        return p;
    }

    @Test
    void ring_5philosophers_noViolation_noDeadlock() throws Exception {
        net = new TestNetwork(5, 50);
        assertEquals(0, dine(5, ring(5), 100, 30));
    }

    @Test
    void anyPairOfForks_notOnlyNeighbours() throws Exception {
        net = new TestNetwork(6, 50);
        int[][] pairs = {{0, 3}, {1, 4}, {2, 5}, {3, 0}, {4, 2}, {5, 1}}; // arbitrary, heavily overlapping
        assertEquals(0, dine(6, pairs, 60, 30));
    }

    @Test
    void allPhilosophersFightForTheSamePairOfForks_everybodyEventuallyEats() throws Exception {
        net = new TestNetwork(5, 50);
        int[][] same = {{1, 3}, {1, 3}, {1, 3}, {1, 3}, {1, 3}};
        assertEquals(0, dine(5, same, 30, 30)); // completion for all = nobody starved
    }

    @Test
    void lostMessages_areRecoveredByRetransmission() throws Exception {
        net = new TestNetwork(5, 20);
        net.requestLoss = 0.3; net.tokenLoss = 0.3;
        assertEquals(0, dine(5, ring(5), 20, 60));
    }

    /** The case that duplicates a fork in naive implementations: the token arrives, only its ACK is lost. */
    @Test
    void lostAcknowledgement_neverDuplicatesTheToken() throws Exception {
        net = new TestNetwork(5, 20);
        net.ackLoss = 0.5;
        assertEquals(0, dine(5, ring(5), 30, 60));
        assertTrue(net.duplicatesDelivered.get() > 0, "the scenario really happened");
        Thread.sleep(300); // let pending retries finish
        for (int f = 0; f < 5; f++) assertTrue(net.holders(f) <= 1, "fork " + f + " has at most one usable token");
    }

    /** Documented limit: a philosopher that crashes WITH a token makes the fork unavailable (no recovery in this protocol). */
    @Test
    void crashedTokenHolder_blocksTheForkItOwns_knownLimit() throws Exception {
        net = new TestNetwork(3, 20);
        net.down.add(2);                       // P2 dies holding the token of fork 2
        pool = Executors.newSingleThreadExecutor();
        Future<?> f = pool.submit(() -> { net.nodes[0].acquire(0, 2); return null; });
        try { f.get(1, TimeUnit.SECONDS); throw new AssertionError("P0 should be blocked"); }
        catch (TimeoutException expected) { assertFalse(f.isDone()); }
        net.down.remove(2);                    // P2 comes back: the system recovers by itself
        f.get(10, TimeUnit.SECONDS);
        assertTrue(net.nodes[0].holds(2));
    }

    @Test
    void fairness_requestsAreServedInTimestampOrder() throws Exception {
        net = new TestNetwork(3, 50);
        // P0 holds fork 0 and eats; P1 then P2 ask for fork 0 (P1 first). P1 must get it before P2.
        net.nodes[0].acquire(0, 1);
        pool = Executors.newFixedThreadPool(2);
        List<Integer> order = java.util.Collections.synchronizedList(new ArrayList<>());
        Future<?> p1 = pool.submit(() -> { net.nodes[1].acquire(0, 1); order.add(1); Thread.sleep(50); net.nodes[1].release(0, 1); return null; });
        Thread.sleep(300); // P1's request is now known everywhere, with a smaller timestamp than P2's
        Future<?> p2 = pool.submit(() -> { net.nodes[2].acquire(0, 2); order.add(2); net.nodes[2].release(0, 2); return null; });
        Thread.sleep(300);
        net.nodes[0].release(0, 1);
        try { p1.get(10, TimeUnit.SECONDS); p2.get(10, TimeUnit.SECONDS); } catch (ExecutionException e) { throw e; }
        assertEquals(List.of(1, 2), order);
    }
}
