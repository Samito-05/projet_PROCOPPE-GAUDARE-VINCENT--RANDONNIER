package fr.cytech.diner.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The flaws of the naive table are PROVEN (deterministically), then shown fixed by the lock. */
class ForkTableTest {

    @Test
    void naive_doubleAttribution_isDeterministicWithABarrierInTheRaceWindow() throws Exception {
        CyclicBarrier bothChecked = new CyclicBarrier(2);
        NaiveForkTable table = new NaiveForkTable(5, () -> {
            try { bothChecked.await(5, TimeUnit.SECONDS); } catch (Exception e) { throw new IllegalStateException(e); }
        });
        ExecutorService ex = Executors.newFixedThreadPool(2);
        Future<Boolean> a = ex.submit(() -> table.take(1, 0));
        Future<Boolean> b = ex.submit(() -> table.take(1, 1));
        // Both threads saw "free" before either one wrote: the SAME fork is granted twice.
        assertTrue(a.get() && b.get(), "naive supervisor must grant fork 1 twice in this interleaving");
        ex.shutdownNow();
    }

    @Test
    void naive_takeBoth_canLeaveAPhilosopherHoldingOnlyOneFork() {
        NaiveForkTable table = new NaiveForkTable(5, () -> { });
        table.take(1, 1);                                  // P1 already holds fork 1
        assertFalse(table.takeBoth(0, 1, 0));              // P0 wants (0,1): refused...
        assertEquals(0, table.owners().get(0));            // ...but fork 0 is now stuck with P0 (hold-and-wait)
    }

    @Test
    void locked_takeBoth_isAllOrNothing() {
        LockedForkTable table = new LockedForkTable(5);
        table.take(1, 1);
        assertFalse(table.takeBoth(0, 1, 0));
        assertEquals(ForkTable.FREE, table.owners().get(0), "no partial reservation");
    }

    @Test
    void locked_takeBoth_retryByTheOwnerIsGranted_otherPhilosopherStillRefused() {
        LockedForkTable table = new LockedForkTable(5);
        assertTrue(table.takeBoth(0, 1, 0));
        assertTrue(table.takeBoth(0, 1, 0), "retry after a lost reply must not lock the owner out");
        assertFalse(table.takeBoth(1, 2, 1));
        assertEquals(ForkTable.FREE, table.owners().get(2), "no partial reservation");
    }

    @Test
    void locked_sameForkIsNeverGrantedTwice_underHeavyContention() throws Exception {
        int threads = 16, rounds = 2000;
        ExecutorService ex = Executors.newFixedThreadPool(threads);
        for (int r = 0; r < rounds; r++) {
            LockedForkTable table = new LockedForkTable(2);
            CountDownLatch go = new CountDownLatch(1);
            AtomicInteger winners = new AtomicInteger();
            List<Future<?>> fs = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                int id = t;
                fs.add(ex.submit(() -> { go.await(); if (table.takeBoth(0, 1, id)) winners.incrementAndGet(); return null; }));
            }
            go.countDown();
            for (Future<?> f : fs) f.get();
            assertEquals(1, winners.get());
        }
        ex.shutdownNow();
    }

    /** Scripted adversarial schedule: nothing in the locked supervisor forbids starvation (no queue). */
    @Test
    void locked_noFairness_aPhilosopherCanStarveUnderAnAdversarialSchedule() {
        LockedForkTable table = new LockedForkTable(5);
        // P1 needs (1,2). P0 uses (0,1) and P2 uses (2,3); they take turns so that one of P1's forks is always busy.
        assertTrue(table.takeBoth(0, 1, 0));
        for (int round = 0; round < 1000; round++) {
            assertFalse(table.takeBoth(1, 2, 1), "P1 refused at round " + round);
            assertTrue(table.takeBoth(2, 3, 2));            // P2 starts before P0 ends
            table.release(0, 0); table.release(1, 0);       // P0 ends
            assertFalse(table.takeBoth(1, 2, 1), "P1 refused again: fork 2 held by P2");
            assertTrue(table.takeBoth(0, 1, 0));            // P0 starts before P2 ends
            table.release(2, 2); table.release(3, 2);       // P2 ends
        }
    }
}
