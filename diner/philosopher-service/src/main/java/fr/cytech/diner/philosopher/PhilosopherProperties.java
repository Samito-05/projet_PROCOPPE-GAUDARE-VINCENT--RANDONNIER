package fr.cytech.diner.philosopher;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * All configuration of a philosopher instance. Every field can be set with an environment variable
 * (PHILOSOPHER_ID, PHILOSOPHER_MODE, ...) which is how Docker / Kubernetes configure the instances.
 */
@ConfigurationProperties("philosopher")
public class PhilosopherProperties {
    /** Strategy used to get the forks. See {@link Mode}. */
    public enum Mode { NONE, SUPERVISED_NAIVE, SUPERVISED_LOCKED, TOKEN, ZOOKEEPER }

    private int id = 0;
    private int count = 5;
    private Mode mode = Mode.NONE;
    /** Forks needed; default = {id, (id+1) % count}. The protocol works for ANY pair, not only neighbours. */
    private List<Integer> forks;
    private String monitorUrl = "";
    /** How events reach the monitor: "http" (default, direct POST) or "kafka" (topic philosopher-events). */
    private String eventTransport = "http";
    private String supervisorUrl = "http://localhost:8091";
    /** Base URLs of ALL philosophers, index = philosopher id (own URL included). */
    private List<String> peers = List.of();
    private String zookeeperConnect = "localhost:2181";
    /** Start the think/eat loop automatically at startup. Tests turn it off and call /dine. */
    private boolean auto = true;
    private long thinkMinMs = 1000, thinkMaxMs = 3000, eatMinMs = 800, eatMaxMs = 2000;
    /** Resend period of unanswered token requests (retransmission). */
    private long retransmitMs = 1500;
    /** HTTP timeouts toward peers / supervisor / monitor. */
    private int httpTimeoutMs = 1500;

    public int getId() { return id; }
    public void setId(int id) { this.id = id; }
    public int getCount() { return count; }
    public void setCount(int count) { this.count = count; }
    public Mode getMode() { return mode; }
    public void setMode(Mode mode) { this.mode = mode; }
    public List<Integer> getForks() { return forks; }
    public void setForks(List<Integer> forks) { this.forks = forks; }
    public String getEventTransport() { return eventTransport; }
    public void setEventTransport(String eventTransport) { this.eventTransport = eventTransport; }
    public String getMonitorUrl() { return monitorUrl; }
    public void setMonitorUrl(String monitorUrl) { this.monitorUrl = monitorUrl; }
    public String getSupervisorUrl() { return supervisorUrl; }
    public void setSupervisorUrl(String supervisorUrl) { this.supervisorUrl = supervisorUrl; }
    public List<String> getPeers() { return peers; }
    public void setPeers(List<String> peers) { this.peers = peers; }
    public String getZookeeperConnect() { return zookeeperConnect; }
    public void setZookeeperConnect(String zookeeperConnect) { this.zookeeperConnect = zookeeperConnect; }
    public boolean isAuto() { return auto; }
    public void setAuto(boolean auto) { this.auto = auto; }
    public long getThinkMinMs() { return thinkMinMs; }
    public void setThinkMinMs(long v) { this.thinkMinMs = v; }
    public long getThinkMaxMs() { return thinkMaxMs; }
    public void setThinkMaxMs(long v) { this.thinkMaxMs = v; }
    public long getEatMinMs() { return eatMinMs; }
    public void setEatMinMs(long v) { this.eatMinMs = v; }
    public long getEatMaxMs() { return eatMaxMs; }
    public void setEatMaxMs(long v) { this.eatMaxMs = v; }
    public long getRetransmitMs() { return retransmitMs; }
    public void setRetransmitMs(long v) { this.retransmitMs = v; }
    public int getHttpTimeoutMs() { return httpTimeoutMs; }
    public void setHttpTimeoutMs(int v) { this.httpTimeoutMs = v; }

    /** The two forks this philosopher needs, in acquisition order. */
    public List<Integer> neededForks() {
        if (mode == Mode.NONE) return List.of(); // nothing is shared
        List<Integer> f = forks != null && forks.size() == 2 ? forks : List.of(id, (id + 1) % count);
        // Naive supervisor: natural order (own fork, then next one) so that the classical deadlock can appear.
        // Every correct strategy uses the sorted order (global resource ordering = no circular wait).
        return mode == Mode.SUPERVISED_NAIVE ? List.copyOf(f) : f.stream().sorted().toList();
    }
}
