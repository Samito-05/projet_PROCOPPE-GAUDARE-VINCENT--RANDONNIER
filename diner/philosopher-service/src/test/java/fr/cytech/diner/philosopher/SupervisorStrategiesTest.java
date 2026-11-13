package fr.cytech.diner.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import fr.cytech.diner.common.ForkTable;
import fr.cytech.diner.common.LockedForkTable;
import fr.cytech.diner.common.NaiveForkTable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SupervisorStrategiesTest {
    private static final int N = 5;

    /** The classical deadlock, forced with a barrier (no sleep, no luck involved). */
    @Test
    void naiveSupervisor_deadlocks_whenEveryoneTakesItsFirstForkBeforeAnySecond() throws Exception {
        ForkTable table = new NaiveForkTable(N, () -> { });
        SupervisorClient client = new TableSupervisorClient(table);
        CyclicBarrier everyoneHoldsFirstFork = new CyclicBarrier(N);
        ExecutorService ex = Executors.newFixedThreadPool(N);
        List<Future<Object>> results = new ArrayList<>();
        for (int i = 0; i < N; i++) {
            int id = i;
            NaiveSupervisorAccess access = new NaiveSupervisorAccess(client, id, () -> {
                try { everyoneHoldsFirstFork.await(5, TimeUnit.SECONDS); } catch (Exception e) { throw new IllegalStateException(e); }
            }, 1, 200); // bounded polling = how the test "sees" an infinite wait
            results.add(ex.submit((Callable<Object>) () -> { access.acquire(id, (id + 1) % N); return null; }));
        }
        int stuck = 0;
        for (Future<Object> f : results) {
            try { f.get(); } catch (ExecutionException e) {
                if (e.getCause() instanceof NaiveSupervisorAccess.GaveUp) stuck++;
            }
        }
        assertEquals(N, stuck, "all philosophers wait forever for a fork held by their neighbour");
        assertTrue(table.owners().stream().noneMatch(o -> o == ForkTable.FREE), "every fork is held: circular wait");
        ex.shutdownNow();
    }

    /** Even without deadlock, the two-step protocol lets two philosophers believe they own the same fork. */
    @Test
    void naiveSupervisor_twoPhilosophersCanBothBeToldTheSameForkIsFree() throws Exception {
        CyclicBarrier bothAsked = new CyclicBarrier(2);
        SupervisorClient client = new TableSupervisorClient(new NaiveForkTable(N, () -> {
            try { bothAsked.await(5, TimeUnit.SECONDS); } catch (Exception e) { throw new IllegalStateException(e); }
        }));
        ExecutorService ex = Executors.newFixedThreadPool(2);
        Future<Boolean> a = ex.submit(() -> client.isFree(1) && client.take(1, 0));
        Future<Boolean> b = ex.submit(() -> client.isFree(1) && client.take(1, 4));
        assertTrue(a.get() && b.get());
        ex.shutdownNow();
    }

    /** With the lock, 5 philosophers eating 200 times never share a fork and never block. */
    @Test
    void lockedSupervisor_noDeadlock_noSharedFork_underConcurrency() throws Exception {
        ForkTable table = new LockedForkTable(N);
        SupervisorClient client = new TableSupervisorClient(table);
        AtomicInteger[] users = new AtomicInteger[N];
        for (int i = 0; i < N; i++) users[i] = new AtomicInteger();
        AtomicInteger violations = new AtomicInteger();
        ExecutorService ex = Executors.newFixedThreadPool(N);
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < N; i++) {
            int id = i;
            ForkAccess access = new LockedSupervisorAccess(client, id, 1);
            fs.add(ex.submit(() -> {
                int a = id, b = (id + 1) % N;
                for (int m = 0; m < 200; m++) {
                    access.acquire(a, b);
                    if (users[a].incrementAndGet() > 1 || users[b].incrementAndGet() > 1) violations.incrementAndGet();
                    Thread.yield();
                    users[a].decrementAndGet(); users[b].decrementAndGet();
                    access.release(a, b);
                }
                return null;
            }));
        }
        for (Future<?> f : fs) f.get(30, TimeUnit.SECONDS); // a deadlock would time out here
        assertEquals(0, violations.get());
        ex.shutdownNow();
    }
}
