package fr.cytech.diner.philosopher;

import fr.cytech.diner.common.PhilosopherEvent;
import fr.cytech.diner.philosopher.token.HttpPeerTransport;
import fr.cytech.diner.philosopher.token.TokenNode;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.context.annotation.Configuration;

/** Chooses the implementation of every strategy from the configuration (one jar, five behaviours). */
@Configuration
public class PhilosopherConfig {

    @Bean
    EventPublisher eventPublisher(PhilosopherProperties p, ObjectProvider<KafkaTemplate<String, PhilosopherEvent>> kafka) {
        if (p.getEventTransport().equals("kafka")) return new KafkaEventPublisher(kafka.getObject());
        if (p.getMonitorUrl().isBlank()) return (PhilosopherEvent e) -> { };
        return new HttpEventPublisher(p.getMonitorUrl(), p.getHttpTimeoutMs());
    }

    @Bean
    @ConditionalOnProperty(name = "philosopher.mode", havingValue = "TOKEN")
    TokenNode tokenNode(PhilosopherProperties p, FaultInjector faults) {
        if (p.getPeers().size() != p.getCount())
            throw new IllegalStateException("philosopher.peers must list the URL of all " + p.getCount() + " philosophers");
        return new TokenNode(p.getId(), p.getCount(),
                new HttpPeerTransport(p.getPeers(), p.getHttpTimeoutMs(), faults), p.getRetransmitMs());
    }

    @Bean
    @org.springframework.context.annotation.Primary // TokenNode is also a ForkAccess: this one picks the strategy
    ForkAccess forkAccess(PhilosopherProperties p, ObjectProvider<TokenNode> tokenNode) {
        return switch (p.getMode()) {
            case NONE -> new ForkAccess() {
                @Override public void acquire(int first, int second) { }
                @Override public void release(int first, int second) { }
            };
            case SUPERVISED_NAIVE -> new NaiveSupervisorAccess(
                    new HttpSupervisorClient(p.getSupervisorUrl(), p.getHttpTimeoutMs()), p.getId(), () -> sleep(Math.random() < 0.2 ? 5000 : 200), 100, Integer.MAX_VALUE); // occasional long pause: deadlock after a few meals
            case SUPERVISED_LOCKED -> new LockedSupervisorAccess(
                    new HttpSupervisorClient(p.getSupervisorUrl(), p.getHttpTimeoutMs()), p.getId(), 100);
            case TOKEN -> tokenNode.getObject();
            case ZOOKEEPER -> new ZooKeeperForkAccess(p.getZookeeperConnect(), 5000);
        };
    }

    @Bean
    Philosopher philosopher(PhilosopherProperties p, ForkAccess access, EventPublisher events) {
        return new Philosopher(p.getId(), p.neededForks(), access, events,
                p.getThinkMinMs(), p.getThinkMaxMs(), p.getEatMinMs(), p.getEatMaxMs());
    }

    private static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
