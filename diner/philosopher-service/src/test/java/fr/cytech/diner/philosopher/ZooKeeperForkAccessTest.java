package fr.cytech.diner.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.Test;

/** Tests with an embedded ZooKeeper (no Docker needed for the tests). */
class ZooKeeperForkAccessTest {

    @Test
    void ring_noViolation_noDeadlock() throws Exception {
        int n = 5;
        try (TestingServer zk = new TestingServer(true)) {
            AtomicInteger[] users = new AtomicInteger[n];
            for (int i = 0; i < n; i++) users[i] = new AtomicInteger();
            AtomicInteger violations = new AtomicInteger();
            ExecutorService ex = Executors.newFixedThreadPool(n);
            List<ZooKeeperForkAccess> clients = new ArrayList<>();
            List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                int id = i;
                ZooKeeperForkAccess access = new ZooKeeperForkAccess(zk.getConnectString(), 5000);
                clients.add(access);
                fs.add(ex.submit(() -> {
                    int a = id, b = (id + 1) % n;
                    for (int m = 0; m < 30; m++) {
                        access.acquire(a, b);
                        if (users[a].incrementAndGet() > 1 || users[b].incrementAndGet() > 1) violations.incrementAndGet();
                        Thread.sleep(1);
                        users[a].decrementAndGet(); users[b].decrementAndGet();
                        access.release(a, b);
                    }
                    return null;
                }));
            }
            for (Future<?> f : fs) f.get(60, TimeUnit.SECONDS);
            assertEquals(0, violations.get());
            clients.forEach(ZooKeeperForkAccess::close);
            ex.shutdownNow();
        }
    }

    /** The advantage over our token protocol: if the holder disappears, ZooKeeper frees its locks by itself. */
    @Test
    void holderDisappears_lockIsFreedAutomatically() throws Exception {
        try (TestingServer zk = new TestingServer(true)) {
            ZooKeeperForkAccess victim = new ZooKeeperForkAccess(zk.getConnectString(), 2000);
            ZooKeeperForkAccess other = new ZooKeeperForkAccess(zk.getConnectString(), 2000);
            ExecutorService ex = Executors.newFixedThreadPool(2);
            ex.submit(() -> { victim.acquire(0, 1); return null; }).get(10, TimeUnit.SECONDS);
            victim.close(); // "crash": the session ends, ephemeral nodes disappear
            ex.submit(() -> { other.acquire(0, 1); return null; }).get(15, TimeUnit.SECONDS); // would block forever with a token lost in a crash
            other.close();
            ex.shutdownNow();
        }
    }
}
