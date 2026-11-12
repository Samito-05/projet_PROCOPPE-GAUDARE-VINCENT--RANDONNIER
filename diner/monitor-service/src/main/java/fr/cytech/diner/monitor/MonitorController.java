package fr.cytech.diner.monitor;

import fr.cytech.diner.common.PhilosopherEvent;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class MonitorController {
    private final MonitorStore store;

    public MonitorController(MonitorStore store) { this.store = store; }

    /** Entry point used by philosophers when the transport is HTTP (default). */
    @PostMapping("/events")
    public ResponseEntity<Void> event(@RequestBody PhilosopherEvent e) {
        store.accept(e);
        return ResponseEntity.accepted().build();
    }

    @GetMapping("/api/state")
    public Map<String, Object> state() { return store.snapshot(); }

    @PostMapping("/api/reset")
    public ResponseEntity<Void> reset() { store.reset(); return ResponseEntity.noContent().build(); }
}
