package fr.cytech.diner.supervisor;

import fr.cytech.diner.common.ForkTable;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * HTTP face of the supervisor. It does NOT check global consistency: it only grants a fork when it
 * is available and accepts its release.
 */
@RestController
public class ForkController {
    private final ForkTable table;

    public ForkController(ForkTable table) { this.table = table; }

    @GetMapping("/fork/{i}")
    public Map<String, Object> available(@PathVariable int i) { return Map.of("fork", i, "free", table.isFree(i)); }

    @PostMapping("/fork/{i}/take")
    public Map<String, Object> take(@PathVariable int i, @RequestParam int philosopher) {
        return Map.of("granted", table.take(i, philosopher));
    }

    @PostMapping("/fork/{i}/release")
    public void release(@PathVariable int i, @RequestParam int philosopher) { table.release(i, philosopher); }

    /** Both forks or none. */
    @PostMapping("/forks/take")
    public Map<String, Object> takeBoth(@RequestParam int a, @RequestParam int b, @RequestParam int philosopher) {
        return Map.of("granted", table.takeBoth(a, b, philosopher));
    }

    @GetMapping("/forks")
    public List<Integer> owners() { return table.owners(); }

    /** Fork numbers come from the network: an unknown fork is a client error, not a 500. */
    @org.springframework.web.bind.annotation.ExceptionHandler(IndexOutOfBoundsException.class)
    public org.springframework.http.ResponseEntity<String> unknownFork(IndexOutOfBoundsException e) {
        return org.springframework.http.ResponseEntity.badRequest().body("unknown fork");
    }
}
