package fr.cytech.diner.philosopher;

import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class FaultController {
    private final FaultInjector faults;
    public FaultController(FaultInjector faults) { this.faults = faults; }

    @GetMapping("/fault")
    public Map<String, Object> get() { return faults.state(); }

    /** Example: POST /fault?down=true  (crash), POST /fault?dropRate=0.3&delayMs=200, POST /fault (back to normal). */
    @PostMapping("/fault")
    public Map<String, Object> set(@RequestParam(defaultValue = "false") boolean down,
                                   @RequestParam(defaultValue = "0") double dropRate,
                                   @RequestParam(defaultValue = "0") long delayMs) {
        faults.configure(down, dropRate, delayMs);
        return faults.state();
    }
}
