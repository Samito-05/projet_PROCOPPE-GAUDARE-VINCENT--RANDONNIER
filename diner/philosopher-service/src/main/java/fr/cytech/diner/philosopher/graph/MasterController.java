package fr.cytech.diner.philosopher.graph;

import fr.cytech.diner.philosopher.PhilosopherProperties;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** This philosopher plays the Master: GET /master/degrees and GET /master/reachable run a computation on the other philosophers. */
@RestController
public class MasterController {
    private final PhilosopherProperties props;

    public MasterController(PhilosopherProperties props) { this.props = props; }

    /** Input from the network: bound it so that one request cannot exhaust the memory. */
    private static boolean validGraph(int nodes, int edges) { return nodes >= 1 && nodes <= 2_000_000 && edges >= 0 && edges <= 10_000_000; }

    private static final String PARTITIONS_ERROR = "partitions must be in [1, 10000]";
    /** Unbounded partitions would allocate one array per partition (memory) or divide by zero (no peers). */
    private static boolean validPartitions(int parts) { return parts >= 1 && parts <= 10_000; }

    private Master master(long timeoutMs, int maxWorkers) {
        List<WorkerClient> workers = new ArrayList<>();
        for (int i = 0; i < props.getPeers().size(); i++)
            if (i != props.getId() && (maxWorkers <= 0 || workers.size() < maxWorkers)) workers.add(new HttpWorkerClient(props.getPeers().get(i), (int) timeoutMs));
        return new Master(workers, timeoutMs, 4);
    }

    @GetMapping("/master/degrees")
    public ResponseEntity<Map<String, Object>> degrees(@RequestParam(defaultValue = "1000") int nodes,
                                                       @RequestParam(defaultValue = "5000") int edges,
                                                       @RequestParam(defaultValue = "1") long seed,
                                                       @RequestParam(defaultValue = "0") int partitions,
                                                       @RequestParam(defaultValue = "3000") long timeoutMs,
                                                       @RequestParam(defaultValue = "0") int workers) {
        if (!validGraph(nodes, edges)) return ResponseEntity.badRequest().body(Map.of("error", "nodes must be in [1, 2000000] and edges in [0, 10000000]"));
        try (Master m = master(timeoutMs, workers)) {
            int parts = partitions > 0 ? partitions : (workers > 0 ? workers : props.getPeers().size() - 1);
            if (!validPartitions(parts)) return ResponseEntity.badRequest().body(Map.of("error", PARTITIONS_ERROR));
            Master.Degrees d = m.degrees(Graph.random(nodes, edges, seed), parts);
            int maxNode = 0;
            for (int i = 1; i < nodes; i++) if (d.in()[i] + d.out()[i] > d.in()[maxNode] + d.out()[maxNode]) maxNode = i;
            return ResponseEntity.ok(Map.of("nodes", nodes, "arcs", edges, "partitions", parts,
                    "maxDegreeNode", maxNode, "maxDegree", d.in()[maxNode] + d.out()[maxNode],
                    "sumOutDegrees", java.util.Arrays.stream(d.out()).asLongStream().sum(),
                    "sumInDegrees", java.util.Arrays.stream(d.in()).asLongStream().sum(), "stats", d.stats()));
        } catch (RuntimeException e) {
            return ResponseEntity.status(502).body(Map.of("error", String.valueOf(e.getMessage())));
        }
    }

    @GetMapping("/master/reachable")
    public ResponseEntity<Map<String, Object>> reachable(@RequestParam(defaultValue = "1000") int nodes,
                                                         @RequestParam(defaultValue = "5000") int edges,
                                                         @RequestParam(defaultValue = "1") long seed,
                                                         @RequestParam int source, @RequestParam int target,
                                                         @RequestParam(defaultValue = "0") int partitions,
                                                         @RequestParam(defaultValue = "3000") long timeoutMs,
                                                       @RequestParam(defaultValue = "0") int workers) {
        if (!validGraph(nodes, edges) || source < 0 || source >= nodes || target < 0 || target >= nodes)
            return ResponseEntity.badRequest().body(Map.of("error", "invalid graph size, source or target"));
        try (Master m = master(timeoutMs, workers)) {
            int parts = partitions > 0 ? partitions : (workers > 0 ? workers : props.getPeers().size() - 1);
            if (!validPartitions(parts)) return ResponseEntity.badRequest().body(Map.of("error", PARTITIONS_ERROR));
            Master.Reachability r = m.reachable(Graph.random(nodes, edges, seed), source, target, parts);
            return ResponseEntity.ok(Map.of("source", source, "target", target, "reachable", r.reachable(),
                    "distance", r.distance(), "stats", r.stats()));
        } catch (RuntimeException e) {
            return ResponseEntity.status(502).body(Map.of("error", String.valueOf(e.getMessage())));
        }
    }
}
