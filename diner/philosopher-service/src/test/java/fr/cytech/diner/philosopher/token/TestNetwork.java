package fr.cytech.diner.philosopher.token;

import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** In-memory "network" between TokenNodes, with failure injection (message loss, lost acknowledgements, dead nodes). */
class TestNetwork {
    final TokenNode[] nodes;
    volatile double requestLoss, tokenLoss, ackLoss;
    final Set<Integer> down = ConcurrentHashMap.newKeySet();
    final AtomicInteger tokenMessages = new AtomicInteger(), duplicatesDelivered = new AtomicInteger();
    private final Random random = new Random(42);

    TestNetwork(int n, long retransmitMs) {
        nodes = new TokenNode[n];
        for (int i = 0; i < n; i++) nodes[i] = new TokenNode(i, n, transportOf(i), retransmitMs);
    }

    private boolean roll(double p) { synchronized (random) { return random.nextDouble() < p; } }

    private Transport transportOf(int from) {
        return new Transport() {
            @Override public void sendRequest(int to, RequestMsg m) throws Exception {
                if (down.contains(to) || down.contains(from) || roll(requestLoss)) throw new Exception("request lost");
                nodes[to].onRequest(m);
            }
            @Override public void sendToken(int to, TokenMsg m) throws Exception {
                tokenMessages.incrementAndGet();
                if (down.contains(to) || down.contains(from) || roll(tokenLoss)) throw new Exception("token lost");
                nodes[to].onToken(m);
                if (roll(ackLoss)) { duplicatesDelivered.incrementAndGet(); throw new Exception("ack lost (token WAS delivered)"); }
            }
        };
    }

    /** Number of philosophers that believe they hold (or are sending) the token of this fork: must always be 1 (or 0 while in flight). */
    int holders(int fork) {
        int c = 0;
        for (TokenNode n : nodes) if (n.holds(fork)) c++;
        return c;
    }

    void close() { for (TokenNode n : nodes) n.close(); }
}
