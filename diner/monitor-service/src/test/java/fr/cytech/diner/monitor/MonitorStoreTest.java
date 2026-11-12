package fr.cytech.diner.monitor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import fr.cytech.diner.common.EventType;
import fr.cytech.diner.common.PhilosopherEvent;
import java.util.List;
import org.junit.jupiter.api.Test;

class MonitorStoreTest {
    private static PhilosopherEvent ev(int p, EventType t, long clock, long wall, int... forks) {
        return evBoot(0, p, t, clock, wall, forks);
    }

    private static PhilosopherEvent evBoot(long boot, int p, EventType t, long clock, long wall, int... forks) {
        return new PhilosopherEvent(p, t, clock, java.util.Arrays.stream(forks).boxed().toList(), wall, boot);
    }

    @Test
    void noViolationWhenMealsDoNotOverlap() {
        MonitorStore s = new MonitorStore();
        s.accept(ev(0, EventType.EATING, 1, 100, 0, 1));
        s.accept(ev(0, EventType.DONE, 2, 200, 0, 1));
        s.accept(ev(1, EventType.EATING, 1, 200, 1, 2)); // starts exactly when the other ends: allowed
        assertTrue(s.violations().isEmpty());
    }

    @Test
    void violationWhenTwoPhilosophersEatWithSameFork() {
        MonitorStore s = new MonitorStore();
        s.accept(ev(0, EventType.EATING, 1, 100, 0, 1));
        s.accept(ev(1, EventType.EATING, 1, 150, 1, 2));
        s.accept(ev(0, EventType.DONE, 2, 300, 0, 1)); // overlap is evaluated when a meal ends
        assertEquals(List.of(new MonitorStore.Violation(1, 0, 1)), s.violations());
    }

    @Test
    void malformedEventIsIgnoredAndSnapshotStillWorks() {
        MonitorStore s = new MonitorStore();
        s.accept(new PhilosopherEvent(0, EventType.EATING, 1, null, 100, 0));
        s.accept(new PhilosopherEvent(0, null, 2, List.of(0, 1), 100, 0));
        assertEquals(0L, s.snapshot().get("totalEvents"));
    }

    @Test
    void restartedPhilosopherIsTrackedAgainAndItsCutMealIsForgotten() {
        MonitorStore s = new MonitorStore();
        s.accept(evBoot(1, 0, EventType.HUNGRY, 7, 50, 0, 1));
        s.accept(evBoot(1, 0, EventType.EATING, 8, 100, 0, 1));   // crashes while eating: no DONE ever
        s.accept(evBoot(2, 0, EventType.HUNGRY, 1, 500, 0, 1));   // new process, clock back to 1
        assertEquals(EventType.HUNGRY, s.lastType(0));
        assertEquals("HUNGRY", ((List<MonitorStore.PhilosopherView>) s.snapshot().get("philosophers")).get(0).state());
        s.accept(ev(1, EventType.EATING, 1, 600, 1, 2));
        s.accept(ev(1, EventType.DONE, 2, 700, 1, 2));
        assertTrue(s.violations().isEmpty(), "the open interval of the crashed meal must not overlap later meals");
    }

    @Test
    void lateArrivalOfDoneDoesNotCreateFalseViolation() {
        MonitorStore s = new MonitorStore();
        s.accept(ev(0, EventType.EATING, 1, 100, 0, 1));
        s.accept(ev(1, EventType.EATING, 1, 210, 1, 2)); // arrives BEFORE the DONE of P0 (network reordering)
        s.accept(ev(0, EventType.DONE, 2, 200, 0, 1));
        assertTrue(s.violations().isEmpty());
    }
}
