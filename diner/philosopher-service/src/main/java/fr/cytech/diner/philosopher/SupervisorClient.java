package fr.cytech.diner.philosopher;

/** What a philosopher can ask the supervisor (HTTP in production, in-process table in tests). */
public interface SupervisorClient {
    boolean isFree(int fork);
    boolean take(int fork, int philosopher);
    boolean takeBoth(int a, int b, int philosopher);
    void release(int fork, int philosopher);
}
