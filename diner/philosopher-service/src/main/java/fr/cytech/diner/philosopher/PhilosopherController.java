package fr.cytech.diner.philosopher;

import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class PhilosopherController {
    private final PhilosopherService service;
    private final PhilosopherProperties props;

    public PhilosopherController(PhilosopherService service, PhilosopherProperties props) {
        this.service = service; this.props = props;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        Philosopher p = service.philosopher();
        return Map.of("id", p.id(), "mode", props.getMode(), "state", p.state(), "meals", p.meals(), "forks", p.forks());
    }

    /** Makes the philosopher dine once (manual trigger used by tests and demos). */
    @PostMapping("/dine")
    public ResponseEntity<Void> dine() {
        return service.dineAsync() ? ResponseEntity.accepted().build() : ResponseEntity.status(409).build();
    }
}
