package fr.cytech.diner.common;

import java.util.List;

/** State of the forks held by the supervisor. */
public interface ForkTable {
    int FREE = -1;

    boolean isFree(int fork);

    /** Gives {@code fork} to {@code philosopher} if available. */
    boolean take(int fork, int philosopher);

    /** Gives both forks, or none (that is the contract; the naive table does NOT honour it). */
    boolean takeBoth(int a, int b, int philosopher);

    /** Accepts the release of a fork; ignored if the philosopher is not the owner. */
    void release(int fork, int philosopher);

    List<Integer> owners();
}
