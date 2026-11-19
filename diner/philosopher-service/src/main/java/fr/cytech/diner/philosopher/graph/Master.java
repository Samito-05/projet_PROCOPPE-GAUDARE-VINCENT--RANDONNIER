package fr.cytech.diner.philosopher.graph;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The Master role: splits the graph, sends tasks to the workers, collects and merges the partial results.
 *
 * Fault tolerance: every call has a timeout; a failed or late task is re-sent to ANOTHER worker (task
 * re-execution). This is safe because tasks are idempotent (pure function of their input) and the master keeps
 * the result of the attempt that completed in time and ignores the others, so nothing is counted twice.
 * A Resilience4j circuit breaker per worker stops sending to a worker that keeps failing.
 */
public class Master implements AutoCloseable {
    public record Stats(int tasks, int attempts, int reassignments, long elapsedMs) { }
    public record Degrees(int[] in, int[] out, Stats stats) { }
    public record Reachability(boolean reachable, int distance, int levels, Stats stats) { }
    public static class TaskFailed extends RuntimeException {
        public TaskFailed(String what, Throwable cause) { super(what + " failed on every worker", cause); }
    }

    private final List<WorkerClient> workers;
    private final List<CircuitBreaker> breakers = new ArrayList<>();
    private final long timeoutMs;
    private final int maxAttempts;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicInteger attempts = new AtomicInteger(), reassignments = new AtomicInteger();

    public Master(List<WorkerClient> workers, long timeoutMs, int maxAttempts) {
        if (workers.isEmpty()) throw new IllegalArgumentException("no worker available");
        this.workers = workers; this.timeoutMs = timeoutMs; this.maxAttempts = maxAttempts;
        CircuitBreakerConfig cfg = CircuitBreakerConfig.custom().minimumNumberOfCalls(4).failureRateThreshold(60)
                .waitDurationInOpenState(Duration.ofSeconds(3)).build();
        for (int i = 0; i < workers.size(); i++) breakers.add(CircuitBreaker.of("worker-" + i, cfg));
    }

    // ------------------------------------------------------------------------------------------ degrees

    public Degrees degrees(Graph g, int partitions) {
        long t0 = System.nanoTime();
        resetCounters();
        List<int[]> parts = Partitioner.split(g, partitions);
        String run = Long.toHexString(System.nanoTime());
        List<Future<DegreeResult>> futures = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            int part = p;
            DegreeTask task = new DegreeTask("deg-" + run + "-" + part, part, parts.get(part));
            futures.add(executor.submit(() -> runWithRetry(part, "degrees task " + task.taskId(), w -> w.degrees(task))));
        }
        int[] in = new int[g.nodes()], out = new int[g.nodes()];
        for (Future<DegreeResult> f : futures) {
            DegreeResult r = join(f);
            r.out().forEach((u, c) -> out[u] += c);
            r.in().forEach((v, c) -> in[v] += c);
        }
        long sumIn = 0, sumOut = 0;
        for (int i = 0; i < g.nodes(); i++) { sumIn += in[i]; sumOut += out[i]; }
        if (sumIn != g.edgeCount() || sumOut != g.edgeCount())   // each arc counted exactly once
            throw new IllegalStateException("double counting or loss: in=" + sumIn + " out=" + sumOut + " arcs=" + g.edgeCount());
        return new Degrees(in, out, stats(partitions, t0));
    }

    // ------------------------------------------------------------------------------------------ reachability

    /** Level-synchronous parallel BFS: at each level every worker expands the frontier nodes it owns. */
    public Reachability reachable(Graph g, int source, int target, int partitions) {
        long t0 = System.nanoTime();
        resetCounters();
        String graphId = "g" + Long.toHexString(System.nanoTime());
        List<int[]> parts = Partitioner.split(g, partitions);
        boolean[] visited = new boolean[g.nodes()];
        visited[source] = true;
        int[] frontier = {source};
        int level = 0, tasks = 0;
        if (source == target) return new Reachability(true, 0, 0, stats(0, t0));
        while (frontier.length > 0) {
            List<List<Integer>> byPartition = new ArrayList<>();
            for (int p = 0; p < partitions; p++) byPartition.add(new ArrayList<>());
            for (int u : frontier) byPartition.get(Partitioner.owner(u, partitions)).add(u);
            List<Future<int[]>> futures = new ArrayList<>();
            for (int p = 0; p < partitions; p++) {
                if (byPartition.get(p).isEmpty()) continue;
                int part = p; int[] nodes = byPartition.get(p).stream().mapToInt(Integer::intValue).toArray();
                tasks++;
                futures.add(executor.submit(() -> runWithRetry(part, "expand partition " + part,
                        w -> expandOn(w, graphId, part, parts.get(part), nodes))));
            }
            List<Integer> next = new ArrayList<>();
            for (Future<int[]> f : futures) {
                for (int v : join(f)) if (!visited[v]) { visited[v] = true; next.add(v); }   // the master de-duplicates
            }
            level++;
            if (visited[target]) return new Reachability(true, level, level, stats(tasks, t0));
            frontier = next.stream().mapToInt(Integer::intValue).toArray();
        }
        return new Reachability(false, -1, level, stats(tasks, t0));
    }

    private int[] expandOn(WorkerClient w, String graphId, int partition, int[] edges, int[] nodes) {
        try { return w.expand(graphId, partition, nodes); }
        catch (PartitionNotLoaded e) {                 // new or restarted worker: send it the partition, then retry
            w.load(graphId, partition, edges);
            return w.expand(graphId, partition, nodes);
        }
    }

    // ------------------------------------------------------------------------------------------ fault tolerance

    private interface Call<T> { T apply(WorkerClient w) throws Exception; }

    /** Tries worker (preferred + k) for k = 0.. until one answers in time. */
    private <T> T runWithRetry(int preferred, String what, Call<T> call) {
        Throwable last = null;
        for (int k = 0; k < maxAttempts; k++) {
            int idx = (preferred + k) % workers.size();
            attempts.incrementAndGet();
            if (k > 0) reassignments.incrementAndGet();
            try {
                Callable<T> c = () -> call.apply(workers.get(idx));
                CompletableFuture<T> f = CompletableFuture.supplyAsync(() -> {
                    try { return breakers.get(idx).executeCallable(c); }
                    catch (RuntimeException e) { throw e; }
                    catch (Exception e) { throw new RuntimeException(e); }
                }, executor);
                try { return f.get(timeoutMs, TimeUnit.MILLISECONDS); }
                catch (TimeoutException e) { f.cancel(true); last = e; }   // late answer, if any, is discarded
                catch (ExecutionException e) { last = e.getCause(); }
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new TaskFailed(what, e); }
        }
        throw new TaskFailed(what, last);
    }

    private <T> T join(Future<T> f) {
        try { return f.get(); }
        catch (ExecutionException e) { throw e.getCause() instanceof RuntimeException r ? r : new RuntimeException(e.getCause()); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IllegalStateException(e); }
    }

    private void resetCounters() { attempts.set(0); reassignments.set(0); }

    private Stats stats(int tasks, long t0) {
        return new Stats(tasks, attempts.get(), reassignments.get(), (System.nanoTime() - t0) / 1_000_000);
    }

    @Override public void close() { executor.shutdownNow(); }
}
