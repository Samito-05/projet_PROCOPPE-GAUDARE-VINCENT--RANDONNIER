package fr.cytech.diner.it;

import static java.time.Duration.ofSeconds;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Several REAL microservices (HTTP between them), checked through the monitor. */
class DinerIntegrationTest {

    @Test
    void independentPhilosophers_everyoneEats_inParallel() {
        try (Cluster c = new Cluster().startMonitor().startPhilosophers(5, "NONE")) {
            await().atMost(ofSeconds(30)).until(() -> c.philosophersSeen() == 5 && c.minMeals() >= 3);
            assertTrue(c.violations().isEmpty());
        }
    }

    @Test
    void lockedSupervisor_noViolation_everyoneEats() {
        try (Cluster c = new Cluster().startMonitor().startSupervisor("locked", 5).startPhilosophers(5, "SUPERVISED_LOCKED")) {
            await().atMost(ofSeconds(40)).until(() -> c.philosophersSeen() == 5 && c.minMeals() >= 3);
            assertTrue(c.violations().isEmpty());
        }
    }

    @Test
    void tokenProtocol_overHttp_noViolation_everyoneEats() {
        try (Cluster c = new Cluster().startMonitor().startPhilosophers(5, "TOKEN")) {
            await().atMost(ofSeconds(60)).until(() -> c.philosophersSeen() == 5 && c.minMeals() >= 5);
            assertEquals(0, c.violations().size());
        }
    }

    @Test
    void delaysAndMessageLoss_theProtocolStaysCorrectAndLive() {
        try (Cluster c = new Cluster().startMonitor().startPhilosophers(5, "TOKEN")) {
            c.fault(1, "dropRate=0.3&delayMs=50");
            c.fault(3, "dropRate=0.2");
            await().atMost(ofSeconds(90)).until(() -> c.philosophersSeen() == 5 && c.minMeals() >= 3);
            assertEquals(0, c.violations().size());
        }
    }

    @Test
    void aPhilosopherIsUnreachableThenRecovers() {
        try (Cluster c = new Cluster().startMonitor().startPhilosophers(5, "TOKEN")) {
            await().atMost(ofSeconds(30)).until(() -> c.philosophersSeen() == 5 && c.minMeals() >= 2);
            c.fault(2, "down=true");                       // P2 stops answering (and sending)
            try { Thread.sleep(2000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            c.fault(2, "");                                // back
            int before = c.minMeals();
            await().atMost(ofSeconds(60)).until(() -> c.minMeals() >= before + 2);
            assertEquals(0, c.violations().size());
        }
    }
}
