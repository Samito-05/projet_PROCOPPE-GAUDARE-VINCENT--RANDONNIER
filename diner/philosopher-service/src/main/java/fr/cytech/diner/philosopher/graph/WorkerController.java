package fr.cytech.diner.philosopher.graph;

import fr.cytech.diner.philosopher.FaultInjector;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** Every philosopher can act as a Worker. Faults (delay / loss / crash) can be injected with POST /fault. */
@RestController
public class WorkerController {
    private final WorkerLogic logic = new WorkerLogic();
    private final FaultInjector faults;

    public WorkerController(FaultInjector faults) { this.faults = faults; }

    @PostMapping("/worker/degrees")
    public ResponseEntity<DegreeResult> degrees(@RequestBody DegreeTask t) {
        if (!ok()) return ResponseEntity.status(503).build();
        return ResponseEntity.ok(logic.degrees(t));
    }

    @PostMapping("/worker/load/{graph}/{partition}")
    public ResponseEntity<Void> load(@PathVariable String graph, @PathVariable int partition, @RequestBody int[] edges) {
        if (!ok()) return ResponseEntity.status(503).build();
        logic.load(graph, partition, edges);
        return ResponseEntity.ok().build();
    }

    @PostMapping("/worker/expand/{graph}/{partition}")
    public ResponseEntity<int[]> expand(@PathVariable String graph, @PathVariable int partition, @RequestBody int[] nodes) {
        if (!ok()) return ResponseEntity.status(503).build();
        try { return ResponseEntity.ok(logic.expand(graph, partition, nodes)); }
        catch (PartitionNotLoaded e) { return ResponseEntity.status(409).build(); }
    }

    private boolean ok() {
        try { faults.apply(); return true; } catch (IllegalStateException e) { return false; }
    }
}
