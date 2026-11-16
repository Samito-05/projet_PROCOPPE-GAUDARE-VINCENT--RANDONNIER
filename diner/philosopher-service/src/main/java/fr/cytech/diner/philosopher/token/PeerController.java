package fr.cytech.diner.philosopher.token;

import fr.cytech.diner.philosopher.FaultInjector;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** Messages received from the other philosophers. Active in TOKEN mode only. */
@RestController
@ConditionalOnProperty(name = "philosopher.mode", havingValue = "TOKEN")
public class PeerController {
    private final TokenNode node;
    private final FaultInjector faults;

    public PeerController(TokenNode node, FaultInjector faults) { this.node = node; this.faults = faults; }

    @PostMapping("/peer/request")
    public ResponseEntity<Void> request(@RequestBody RequestMsg m) {
        if (!accept()) return ResponseEntity.status(503).build();
        node.onRequest(m);
        return ResponseEntity.ok().build();
    }

    @PostMapping("/peer/token")
    public ResponseEntity<Void> token(@RequestBody TokenMsg m) {
        if (!accept()) return ResponseEntity.status(503).build();
        node.onToken(m); // the 200 below is the acknowledgement: sent only after the token is recorded
        return ResponseEntity.ok().build();
    }

    private boolean accept() {
        try { faults.apply(); return true; } catch (IllegalStateException e) { return false; }
    }

    /** Fork numbers come from the network: an unknown fork is a client error, not a 500. */
    @org.springframework.web.bind.annotation.ExceptionHandler(IndexOutOfBoundsException.class)
    public org.springframework.http.ResponseEntity<String> unknownFork(IndexOutOfBoundsException e) {
        return org.springframework.http.ResponseEntity.badRequest().body("unknown fork");
    }
}
