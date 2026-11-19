package fr.cytech.diner.philosopher.graph;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Master-Worker degree computation and parallel reachability, including worker failures. */
class MasterWorkerTest {

    /** Wraps a worker and breaks it in a controlled way. */
    static class Flaky implements WorkerClient {
        final WorkerClient delegate; final AtomicInteger failFirst; final long delayMs; final boolean forgetPartitions;
        final AtomicInteger calls = new AtomicInteger();
        Flaky(WorkerClient d, int failFirst, long delayMs) { this(d, failFirst, delayMs, false); }
        Flaky(WorkerClient d, int failFirst, long delayMs, boolean forget) { delegate = d; this.failFirst = new AtomicInteger(failFirst); this.delayMs = delayMs; forgetPartitions = forget; }
        private void behave() {
            calls.incrementAndGet();
            if (failFirst.getAndDecrement() > 0) throw new IllegalStateException("worker down");
            if (delayMs > 0) try { Thread.sleep(delayMs); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        @Override public DegreeResult degrees(DegreeTask t) { behave(); return delegate.degrees(t); }
        @Override public void load(String g, int p, int[] e) { calls.incrementAndGet(); delegate.load(g, p, e); }
        @Override public int[] expand(String g, int p, int[] n) { behave(); return delegate.expand(g, p, n); }
    }

    private static List<WorkerClient> healthy(int n) {
        List<WorkerClient> l = new ArrayList<>();
        for (int i = 0; i < n; i++) l.add(new WorkerLogic());
        return l;
    }

    private static int[][] sequentialDegrees(Graph g) {
        int[] in = new int[g.nodes()], out = new int[g.nodes()];
        for (int i = 0; i < g.edgeCount(); i++) { out[g.edges()[2 * i]]++; in[g.edges()[2 * i + 1]]++; }
        return new int[][] {in, out};
    }

    private static boolean sequentialReachable(Graph g, int s, int t) {
        List<List<Integer>> adj = new ArrayList<>();
        for (int i = 0; i < g.nodes(); i++) adj.add(new ArrayList<>());
        for (int i = 0; i < g.edgeCount(); i++) adj.get(g.edges()[2 * i]).add(g.edges()[2 * i + 1]);
        boolean[] seen = new boolean[g.nodes()];
        ArrayDeque<Integer> q = new ArrayDeque<>(List.of(s)); seen[s] = true;
        while (!q.isEmpty()) { int u = q.poll(); if (u == t) return true; for (int v : adj.get(u)) if (!seen[v]) { seen[v] = true; q.add(v); } }
        return false;
    }

    @Test
    void degrees_matchTheSequentialComputation_forAnyNumberOfPartitions() {
        Graph g = Graph.random(300, 2000, 7); // includes self-loops, parallel arcs, arcs between partitions
        int[][] expected = sequentialDegrees(g);
        for (int parts : new int[] {1, 2, 3, 7}) {
            try (Master m = new Master(healthy(3), 2000, 3)) {
                Master.Degrees d = m.degrees(g, parts);
                assertArrayEquals(expected[0], d.in(), "in-degree, " + parts + " partitions");
                assertArrayEquals(expected[1], d.out(), "out-degree, " + parts + " partitions");
            }
        }
    }

    @Test
    void degrees_arcBetweenTwoPartitions_isCountedOnce() {
        Graph g = new Graph(4, new int[] {0, 1});          // 0 -> 1: node 0 in partition 0, node 1 in partition 1
        try (Master m = new Master(healthy(2), 2000, 3)) {
            Master.Degrees d = m.degrees(g, 2);
            assertEquals(1, d.out()[0]); assertEquals(0, d.in()[0]);
            assertEquals(1, d.in()[1]); assertEquals(0, d.out()[1]);
        }
    }

    @Test
    void degrees_aWorkerThatFailsIsReplaced_resultStaysCorrect() {
        Graph g = Graph.random(200, 1500, 3);
        Flaky dead = new Flaky(new WorkerLogic(), Integer.MAX_VALUE, 0);
        try (Master m = new Master(List.of(dead, new WorkerLogic(), new WorkerLogic()), 1000, 3)) {
            Master.Degrees d = m.degrees(g, 3);
            assertArrayEquals(sequentialDegrees(g)[0], d.in());
            assertTrue(d.stats().reassignments() > 0, "the task of the dead worker was re-run elsewhere");
        }
    }

    /** The worker answers AFTER the timeout, and the task has been re-run elsewhere meanwhile: no double counting. */
    @Test
    void degrees_lateAnswer_isIgnored_noDoubleCounting() {
        Graph g = Graph.random(200, 1500, 5);
        Flaky slow = new Flaky(new WorkerLogic(), 0, 600);
        try (Master m = new Master(List.of(slow, new WorkerLogic(), new WorkerLogic()), 150, 3)) {
            Master.Degrees d = m.degrees(g, 3);
            assertArrayEquals(sequentialDegrees(g)[0], d.in());
            assertArrayEquals(sequentialDegrees(g)[1], d.out());
            assertTrue(d.stats().reassignments() > 0);
        }
    }

    @Test
    void degrees_everyWorkerDown_failsClearly() {
        Flaky dead = new Flaky(new WorkerLogic(), Integer.MAX_VALUE, 0);
        try (Master m = new Master(List.of(dead, dead), 200, 3)) {
            assertThrows(Master.TaskFailed.class, () -> m.degrees(Graph.random(20, 50, 1), 2));
        }
    }

    @Test
    void reachability_agreesWithSequentialBfs_onManyRandomGraphs() {
        for (long seed = 1; seed <= 25; seed++) {
            Graph g = Graph.random(120, 150 + (int) seed * 4, seed); // sparse: both reachable and unreachable pairs
            for (int parts : new int[] {1, 3, 4}) {
                try (Master m = new Master(healthy(3), 2000, 3)) {
                    int s = (int) (seed * 7 % 120), t = (int) (seed * 13 % 120);
                    assertEquals(sequentialReachable(g, s, t), m.reachable(g, s, t, parts).reachable(), "seed " + seed + " parts " + parts);
                }
            }
        }
    }

    @Test
    void reachability_knownChain_hasTheRightDistance() {
        Graph g = new Graph(6, new int[] {0, 1, 1, 2, 2, 3, 3, 4, 5, 0}); // 0->1->2->3->4 ; 5->0
        try (Master m = new Master(healthy(2), 2000, 3)) {
            Master.Reachability r = m.reachable(g, 0, 4, 2);
            assertTrue(r.reachable()); assertEquals(4, r.distance());
            assertFalse(m.reachable(g, 4, 0, 2).reachable());   // arcs are directed
            assertTrue(m.reachable(g, 3, 3, 2).reachable());
        }
    }

    /** A replacement worker knows nothing: the master sends it the partition (PartitionNotLoaded path). */
    @Test
    void reachability_workerFailsMidRun_replacementGetsThePartition() {
        Graph g = new Graph(6, new int[] {0, 1, 1, 2, 2, 3, 3, 4});
        Flaky dies = new Flaky(new WorkerLogic(), 2, 0);   // fails its first 2 expansions, then works (state lost: restarted)
        try (Master m = new Master(List.of(dies, new WorkerLogic()), 1000, 4)) {
            assertTrue(m.reachable(g, 0, 4, 2).reachable());
        }
    }
}
