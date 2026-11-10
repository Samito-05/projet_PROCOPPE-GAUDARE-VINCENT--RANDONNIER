package fr.cytech.diner.philosopher;

import fr.cytech.diner.common.EventType;
import fr.cytech.diner.common.LamportClock;
import fr.cytech.diner.common.PhilosopherEvent;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The life of ONE philosopher: think, get hungry, take the forks, eat, put the forks back.
 * Plain class (no Spring) so it can be unit-tested with Mockito.
 */
public class Philosopher {
    public enum State { THINKING, HUNGRY, EATING }

    private final int id;
    private final List<Integer> forks; // sorted, may be empty
    private final ForkAccess access;
    private final EventPublisher events;
    private final LamportClock clock = new LamportClock();
    private final long bootId = System.currentTimeMillis(); // a restarted process gets a new one: the monitor resets its clock
    private final Random random = new Random();
    private final long thinkMin, thinkMax, eatMin, eatMax;
    private volatile State state = State.THINKING;
    private final AtomicInteger meals = new AtomicInteger();

    public Philosopher(int id, List<Integer> forks, ForkAccess access, EventPublisher events,
                       long thinkMin, long thinkMax, long eatMin, long eatMax) {
        this.id = id; this.forks = forks; this.access = access; this.events = events;
        this.thinkMin = thinkMin; this.thinkMax = thinkMax; this.eatMin = eatMin; this.eatMax = eatMax;
    }

    /** One full cycle: think -> hungry -> eating -> done. */
    public void dineOnce() throws InterruptedException {
        sleepBetween(thinkMin, thinkMax);                       // 1. think
        becomeHungry();                                         // 2. hungry
        if (!forks.isEmpty()) access.acquire(forks.get(0), forks.get(1));
        state = State.EATING;                                   // 3. eat
        emit(EventType.EATING);
        try {
            sleepBetween(eatMin, eatMax);
        } finally {
            // DONE is emitted BEFORE the forks are released: the monitor's interval [EATING, DONE]
            // then never overlaps with the next owner's interval.
            emit(EventType.DONE);
            meals.incrementAndGet();
            state = State.THINKING;                             // 4. back to thinking
            if (!forks.isEmpty()) access.release(forks.get(0), forks.get(1));
        }
    }

    private void becomeHungry() {
        state = State.HUNGRY;
        emit(EventType.HUNGRY);
    }

    private void emit(EventType type) {
        events.publish(new PhilosopherEvent(id, type, clock.tick(), forks, System.currentTimeMillis(), bootId));
    }

    private void sleepBetween(long min, long max) throws InterruptedException {
        long d = max > min ? min + random.nextLong(max - min + 1) : min;
        if (d > 0) Thread.sleep(d);
    }

    public int id() { return id; }
    public State state() { return state; }
    public int meals() { return meals.get(); }
    public List<Integer> forks() { return forks; }
}
