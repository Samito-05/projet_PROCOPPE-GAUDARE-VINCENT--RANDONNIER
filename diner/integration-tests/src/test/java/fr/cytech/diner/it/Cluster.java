package fr.cytech.diner.it;

import fr.cytech.diner.monitor.MonitorApplication;
import fr.cytech.diner.philosopher.PhilosopherApplication;
import fr.cytech.diner.supervisor.SupervisorApplication;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.web.client.RestClient;

/** Starts real services (own Tomcat, own port) in the test JVM. */
final class Cluster implements AutoCloseable {
    final List<ConfigurableApplicationContext> contexts = new ArrayList<>();
    final List<Integer> philosopherPorts = new ArrayList<>();
    int monitorPort, supervisorPort;
    private final RestClient http = RestClient.create();

    static int freePort() {
        try (ServerSocket s = new ServerSocket(0)) { return s.getLocalPort(); }
        catch (IOException e) { throw new IllegalStateException(e); }
    }

    Cluster startMonitor() {
        monitorPort = freePort();
        contexts.add(MonitorApplication.start("--server.port=" + monitorPort));
        return this;
    }

    Cluster startSupervisor(String mode, int forks) {
        supervisorPort = freePort();
        contexts.add(SupervisorApplication.start("--server.port=" + supervisorPort, "--supervisor.mode=" + mode, "--supervisor.forks=" + forks));
        return this;
    }

    /** Starts {@code n} philosophers. Ports are reserved first because every philosopher must know all the URLs. */
    Cluster startPhilosophers(int n, String mode, String... extra) {
        // A reserved port can be taken by another process before Tomcat binds it: retry with new ports.
        for (int attempt = 1; ; attempt++) {
            int firstNew = contexts.size();
            try { return tryStartPhilosophers(n, mode, extra); }
            catch (RuntimeException e) {
                while (contexts.size() > firstNew) contexts.remove(contexts.size() - 1).close();
                philosopherPorts.clear();
                if (attempt == 3) throw e;
            }
        }
    }

    private Cluster tryStartPhilosophers(int n, String mode, String... extra) {
        for (int i = 0; i < n; i++) philosopherPorts.add(freePort());
        String peers = String.join(",", philosopherPorts.stream().map(p -> "http://localhost:" + p).toList());
        for (int i = 0; i < n; i++) {
            List<String> args = new ArrayList<>(List.of(
                    "--server.port=" + philosopherPorts.get(i), "--philosopher.id=" + i, "--philosopher.count=" + n,
                    "--philosopher.mode=" + mode, "--philosopher.peers=" + peers,
                    "--philosopher.monitor-url=http://localhost:" + monitorPort,
                    "--philosopher.supervisor-url=http://localhost:" + supervisorPort,
                    "--philosopher.think-min-ms=10", "--philosopher.think-max-ms=80",
                    "--philosopher.eat-min-ms=10", "--philosopher.eat-max-ms=60",
                    "--philosopher.retransmit-ms=100", "--philosopher.http-timeout-ms=500"));
            for (String x : extra) { String key = x.substring(0, x.indexOf('=') + 1); args.removeIf(a -> a.startsWith(key)); } // extras override defaults
            args.addAll(List.of(extra));
            contexts.add(PhilosopherApplication.start(args.toArray(String[]::new)));
        }
        return this;
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> monitorState() {
        return http.get().uri("http://localhost:" + monitorPort + "/api/state").retrieve().body(Map.class);
    }

    int minMeals() {
        List<Map<String, Object>> ps = (List<Map<String, Object>>) monitorState().get("philosophers");
        return ps.stream().mapToInt(p -> (Integer) p.get("meals")).min().orElse(0);
    }

    int philosophersSeen() { return ((List<?>) monitorState().get("philosophers")).size(); }

    List<?> violations() { return (List<?>) monitorState().get("violations"); }

    void fault(int philosopher, String query) {
        http.post().uri("http://localhost:" + philosopherPorts.get(philosopher) + "/fault?" + query).retrieve().toBodilessEntity();
    }

    @Override public void close() { for (int i = contexts.size() - 1; i >= 0; i--) contexts.get(i).close(); }
}
