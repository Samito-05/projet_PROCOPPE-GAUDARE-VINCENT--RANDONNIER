package fr.cytech.diner.common;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Same contract, but every access to the shared state is a critical section protected by one lock.
 * takeBoth checks BOTH forks and reserves BOTH inside the same critical section: it is atomic.
 */
public class LockedForkTable implements ForkTable {
    private final ReentrantLock lock = new ReentrantLock();
    private final int[] owner;

    public LockedForkTable(int forks) {
        owner = new int[forks];
        Arrays.fill(owner, FREE);
    }

    @Override public boolean isFree(int fork) {
        lock.lock();
        try { return owner[fork] == FREE; } finally { lock.unlock(); }
    }

    @Override public boolean take(int fork, int philosopher) {
        lock.lock();
        try {
            if (owner[fork] != FREE) return false;
            owner[fork] = philosopher;
            return true;
        } finally { lock.unlock(); }
    }

    @Override public boolean takeBoth(int a, int b, int philosopher) {
        lock.lock();
        try {
            // A fork already owned by the caller counts as free: a retry after a lost HTTP reply must not lock it out forever.
            if ((owner[a] != FREE && owner[a] != philosopher) || (owner[b] != FREE && owner[b] != philosopher)) return false;
            owner[a] = philosopher;
            owner[b] = philosopher;
            return true;
        } finally { lock.unlock(); }
    }

    @Override public void release(int fork, int philosopher) {
        lock.lock();
        try { if (owner[fork] == philosopher) owner[fork] = FREE; } finally { lock.unlock(); }
    }

    @Override public List<Integer> owners() {
        lock.lock();
        try { return Arrays.stream(owner).boxed().toList(); } finally { lock.unlock(); }
    }
}
