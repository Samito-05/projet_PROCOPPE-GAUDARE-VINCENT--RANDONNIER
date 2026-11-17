package fr.cytech.diner.philosopher;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.curator.retry.ExponentialBackoffRetry;

/**
 * Same problem solved with an external coordination service. One Curator
 * {@link InterProcessMutex} (a distributed lock on ZooKeeper) per fork, taken in increasing fork order
 * (same deadlock-avoidance rule as the token protocol). ZooKeeper queues the waiters FIFO
 * (sequential ephemeral nodes) and releases the lock itself if the holder's session dies.
 *
 * InterProcessMutex is owned by the acquiring THREAD: acquire and release must run on the same thread,
 * which is the case here (both are called inside Philosopher.dineOnce()).
 */
public class ZooKeeperForkAccess implements ForkAccess, AutoCloseable {
    private final CuratorFramework client;
    private final Map<Integer, InterProcessMutex> locks = new ConcurrentHashMap<>();

    public ZooKeeperForkAccess(String connectString, int sessionTimeoutMs) {
        client = CuratorFrameworkFactory.builder().connectString(connectString)
                .sessionTimeoutMs(sessionTimeoutMs).connectionTimeoutMs(5000)
                .retryPolicy(new ExponentialBackoffRetry(200, 5)).build();
        client.start();
    }

    private InterProcessMutex lock(int fork) {
        return locks.computeIfAbsent(fork, f -> new InterProcessMutex(client, "/diner/forks/" + f));
    }

    @Override public void acquire(int first, int second) throws InterruptedException {
        int lo = Math.min(first, second), hi = Math.max(first, second);
        try {
            lock(lo).acquire();
            try { lock(hi).acquire(); }
            catch (Exception e) { releaseQuietly(lo); throw e; }
        } catch (InterruptedException e) { throw e; }
        catch (Exception e) { throw new IllegalStateException("zookeeper lock failed: " + e, e); }
    }

    @Override public void release(int first, int second) {
        releaseQuietly(Math.max(first, second));
        releaseQuietly(Math.min(first, second));
    }

    private void releaseQuietly(int fork) {
        try { lock(fork).release(); } catch (Exception ignored) { /* not owned or session lost: ZooKeeper already freed it */ }
    }

    @Override public void close() { client.close(); }
}
