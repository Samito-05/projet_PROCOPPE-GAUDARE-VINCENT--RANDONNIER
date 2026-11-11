package fr.cytech.diner.philosopher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;

import fr.cytech.diner.common.EventType;
import fr.cytech.diner.common.PhilosopherEvent;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class PhilosopherTest {

    @Test
    void cycleEmitsHungryEatingDone_withStrictlyIncreasingLocalClock() throws Exception {
        List<PhilosopherEvent> events = new ArrayList<>();
        Philosopher p = new Philosopher(3, List.of(), mock(ForkAccess.class), events::add, 0, 0, 0, 0);
        p.dineOnce();
        p.dineOnce();
        assertEquals(List.of(EventType.HUNGRY, EventType.EATING, EventType.DONE, EventType.HUNGRY, EventType.EATING, EventType.DONE),
                events.stream().map(PhilosopherEvent::type).toList());
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), events.stream().map(PhilosopherEvent::clock).toList());
        assertEquals(2, p.meals());
        assertEquals(Philosopher.State.THINKING, p.state());
    }

    @Test
    void forksAreTakenBeforeEatingAndReleasedAfterDone() throws Exception {
        ForkAccess access = mock(ForkAccess.class);
        EventPublisher events = mock(EventPublisher.class);
        Philosopher p = new Philosopher(0, List.of(0, 1), access, events, 0, 0, 0, 0);
        p.dineOnce();
        InOrder order = inOrder(events, access);
        order.verify(events).publish(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.HUNGRY));
        order.verify(access).acquire(0, 1);
        order.verify(events).publish(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.EATING));
        order.verify(events).publish(org.mockito.ArgumentMatchers.argThat(e -> e.type() == EventType.DONE));
        order.verify(access).release(0, 1); // DONE is published before the release (monitor intervals never overlap)
    }

    @Test
    void forksAreNotReleasedWhenAcquireFails() throws Exception {
        ForkAccess access = mock(ForkAccess.class);
        doThrow(new IllegalStateException("boom")).when(access).acquire(0, 1);
        Philosopher p = new Philosopher(0, List.of(0, 1), access, e -> { }, 0, 0, 0, 0);
        try { p.dineOnce(); } catch (IllegalStateException expected) { /* fine */ }
        org.mockito.Mockito.verify(access, org.mockito.Mockito.never()).release(any(Integer.class), any(Integer.class));
    }
}
