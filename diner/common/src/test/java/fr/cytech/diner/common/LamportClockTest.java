package fr.cytech.diner.common;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class LamportClockTest {
    @Test
    void tickIncrements() {
        LamportClock c = new LamportClock();
        assertEquals(1, c.tick());
        assertEquals(2, c.tick());
    }

    @Test
    void updateJumpsAheadOfReceivedTime() {
        LamportClock c = new LamportClock();
        c.tick();
        assertEquals(11, c.update(10));
        assertEquals(12, c.update(3)); // older message never moves the clock back
    }
}
