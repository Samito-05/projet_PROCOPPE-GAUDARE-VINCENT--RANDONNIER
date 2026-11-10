package fr.cytech.diner.common;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicIntegerArray;

/**
 * Naive supervisor. No lock: "is it free?" then "take it" are two separate steps
 * (check-then-act race). takeBoth is take(a) then take(b): a philosopher can end up with ONE fork only.
 * {@code gap} is run between check and write: it widens the race window (demo) or synchronises threads (tests).
 */
public class NaiveForkTable implements ForkTable {
    private final AtomicIntegerArray owner; // atomic reads/writes, but the check+write sequence is NOT atomic
    private final Runnable gap;

    public NaiveForkTable(int forks, Runnable gap) {
        owner = new AtomicIntegerArray(forks);
        for (int i = 0; i < forks; i++) owner.set(i, FREE);
        this.gap = gap;
    }

    @Override public boolean isFree(int fork) { return owner.get(fork) == FREE; }

    @Override public boolean take(int fork, int philosopher) {
        if (owner.get(fork) == FREE) {      // check
            gap.run();                      // <- another thread can pass the same check here
            owner.set(fork, philosopher);   // act (overwrites silently: double attribution)
            return true;
        }
        return false;
    }

    @Override public boolean takeBoth(int a, int b, int philosopher) {
        return take(a, philosopher) && take(b, philosopher); // not atomic: may keep only fork a
    }

    @Override public void release(int fork, int philosopher) {
        if (owner.get(fork) == philosopher) owner.set(fork, FREE);
    }

    @Override public List<Integer> owners() {
        List<Integer> l = new ArrayList<>();
        for (int i = 0; i < owner.length(); i++) l.add(owner.get(i));
        return l;
    }
}
