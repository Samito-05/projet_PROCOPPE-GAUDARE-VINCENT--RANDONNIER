package fr.cytech.diner.common;

/** Lamport logical clock. Thread-safe; every method is atomic. */
public final class LamportClock {
    private long time;

    /** Local event or message send: increments and returns the new time. */
    public synchronized long tick() { return ++time; }

    /** Message receive: time = max(local, received) + 1. */
    public synchronized long update(long received) {
        time = Math.max(time, received) + 1;
        return time;
    }

    public synchronized long get() { return time; }
}
