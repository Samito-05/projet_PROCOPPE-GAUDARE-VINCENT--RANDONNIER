package fr.cytech.diner.it;

import fr.cytech.diner.philosopher.graph.Graph;
import fr.cytech.diner.philosopher.graph.Master;
import fr.cytech.diner.philosopher.graph.WorkerLogic;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;

/**
 * Measured execution times for 1..8 workers and several graph sizes.
 * Run: ./mvnw -pl integration-tests verify -Dgroups=benchmark -DexcludedGroups=none -Dtest=GraphBenchmark
 * Output: docs/benchmark-results.md. Everything runs on ONE machine.
 */
@Tag("benchmark")
class GraphBenchmark {
    private static final int[][] SIZES = {{10_000, 100_000}, {100_000, 1_000_000}, {300_000, 3_000_000}};
    private static final int[] WORKERS = {1, 2, 4, 8};
    private static final int RUNS = 5;
    private final RestClient http = RestClient.create();

    @SuppressWarnings("unchecked")
    private long time(Cluster c, String path) {
        Map<String, Object> r = http.get().uri("http://localhost:" + c.philosopherPorts.get(0) + path).retrieve().body(Map.class);
        return ((Number) ((Map<String, Object>) r.get("stats")).get("elapsedMs")).longValue();
    }

    private long median(List<Long> l) { Collections.sort(l); return l.get(l.size() / 2); }

    @Test
    void run() throws Exception {
        StringBuilder md = new StringBuilder();
        md.append("| nodes | arcs | workers | degrees (ms) | reachability (ms) |\n|---:|---:|---:|---:|---:|\n");
        try (Cluster c = new Cluster().startPhilosophers(9, "NONE", "--philosopher.auto=false", "--philosopher.http-timeout-ms=60000")) {
            for (int[] size : SIZES) {
                int n = size[0], m = size[1];
                Graph g = Graph.random(n, m, 1);
                // reference: same algorithm, one in-process worker, no network
                long[] local = new long[2];
                try (Master ref = new Master(List.of(new WorkerLogic()), 600_000, 1)) {
                    ref.degrees(g, 1); ref.reachable(g, 0, n - 1, 1); // warm-up
                    local[0] = ref.degrees(g, 1).stats().elapsedMs();
                    local[1] = ref.reachable(g, 0, n - 1, 1).stats().elapsedMs();
                }
                md.append(String.format("| %d | %d | in-process (no HTTP) | %d | %d |%n", n, m, local[0], local[1]));
                for (int w : WORKERS) {
                    String base = "nodes=" + n + "&edges=" + m + "&seed=1&workers=" + w + "&timeoutMs=600000";
                    time(c, "/master/degrees?" + base); time(c, "/master/reachable?source=0&target=" + (n - 1) + "&" + base); // warm-up
                    List<Long> d = new ArrayList<>(), r = new ArrayList<>();
                    for (int i = 0; i < RUNS; i++) {
                        d.add(time(c, "/master/degrees?" + base));
                        r.add(time(c, "/master/reachable?source=0&target=" + (n - 1) + "&" + base));
                    }
                    md.append(String.format("| %d | %d | %d | %d | %d |%n", n, m, w, median(d), median(r)));
                    System.out.println("BENCH n=" + n + " m=" + m + " w=" + w + " degrees=" + median(d) + "ms reach=" + median(r) + "ms");
                }
            }
        }
        Files.writeString(Path.of("../docs/benchmark-results.md"), md.toString());
    }
}
