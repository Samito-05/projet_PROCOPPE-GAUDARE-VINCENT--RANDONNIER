package fr.cytech.diner.philosopher;

/**
 * How a philosopher obtains its two forks. One implementation per resolution strategy
 * (supervisor naive / locked, token protocol, ZooKeeper). Strategy pattern: {@link Philosopher} does not know which.
 */
public interface ForkAccess {
    /** Blocks until both forks are held exclusively. {@code first} is the fork to take first. */
    void acquire(int first, int second) throws InterruptedException;

    /** Releases both forks. Never blocks long. */
    void release(int first, int second);
}
