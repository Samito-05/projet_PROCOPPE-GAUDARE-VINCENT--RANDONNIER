package fr.cytech.diner.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import fr.cytech.diner.philosopher.graph.Graph;
import fr.cytech.diner.philosopher.graph.Master;
import fr.cytech.diner.philosopher.graph.WorkerLogic;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.web.client.RestClient;

/** Over real HTTP: philosopher 0 is the Master, the 4 others are Workers. */
class GraphIntegrationTest {
    private final RestClient http = RestClient.create();

    @SuppressWarnings("unchecked")
    private Map<String, Object> get(Cluster c, String path) {
        return http.get().uri("http://localhost:" + c.philosopherPorts.get(0) + path).retrieve().body(Map.class);
    }

    @Test
    void degrees_overHttp_matchALocalComputation_evenWithADeadWorker() {
        try (Cluster c = new Cluster().startPhilosophers(5, "NONE", "--philosopher.auto=false")) {
            Graph g = Graph.random(2000, 10000, 42);
            Map<String, Object> ok = get(c, "/master/degrees?nodes=2000&edges=10000&seed=42");
            assertEquals(10000, ((Number) ok.get("sumOutDegrees")).intValue());
            assertEquals(10000, ((Number) ok.get("sumInDegrees")).intValue());

            Master.Degrees ref;
            try (Master m = new Master(List.of(new WorkerLogic()), 5000, 1)) { ref = m.degrees(g, 1); }
            int best = 0; for (int i = 1; i < 2000; i++) if (ref.in()[i] + ref.out()[i] > ref.in()[best] + ref.out()[best]) best = i;
            assertEquals(best, ((Number) ok.get("maxDegreeNode")).intValue());

            c.fault(2, "down=true");                                   // worker 2 crashes
            Map<String, Object> degraded = get(c, "/master/degrees?nodes=2000&edges=10000&seed=42&timeoutMs=800");
            assertEquals(10000, ((Number) degraded.get("sumInDegrees")).intValue(), "result still exact");
            assertEquals(best, ((Number) degraded.get("maxDegreeNode")).intValue());
            @SuppressWarnings("unchecked") Map<String, Object> stats = (Map<String, Object>) degraded.get("stats");
            assertTrue(((Number) stats.get("reassignments")).intValue() > 0, "tasks of the dead worker were re-run");
        }
    }

    @Test
    void reachability_overHttp_matchesALocalComputation() {
        try (Cluster c = new Cluster().startPhilosophers(4, "NONE", "--philosopher.auto=false")) {
            Graph g = Graph.random(500, 700, 9);
            try (Master local = new Master(List.of(new WorkerLogic()), 5000, 1)) {
                for (int[] st : new int[][] {{0, 1}, {3, 400}, {10, 10}, {7, 250}}) {
                    boolean expected = local.reachable(g, st[0], st[1], 1).reachable();
                    Map<String, Object> r = get(c, "/master/reachable?nodes=500&edges=700&seed=9&source=" + st[0] + "&target=" + st[1]);
                    assertEquals(expected, r.get("reachable"), "pair " + st[0] + "->" + st[1]);
                }
            }
        }
    }
}
