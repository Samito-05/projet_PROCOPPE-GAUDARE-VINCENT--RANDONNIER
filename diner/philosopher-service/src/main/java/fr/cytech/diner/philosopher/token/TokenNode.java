package fr.cytech.diner.philosopher.token;

import fr.cytech.diner.common.LamportClock;
import fr.cytech.diner.philosopher.ForkAccess;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Distributed mutual exclusion by tokens. One TokenNode per philosopher; no central decider.
 *
 * <h3>Protocol in one paragraph</h3>
 * Fork f has ONE token, initially held by philosopher f. To eat, a philosopher needs two forks {lo &lt; hi}.
 * It acquires them ONE AFTER THE OTHER IN INCREASING ORDER (lo first): it broadcasts REQUEST(fork, seq, lamport ts),
 * waits for the token, then does the same for hi. A holder that does not need the fork "protected" gives the
 * token to the pending request with the smallest (timestamp, id). The token carries, for each philosopher,
 * the last request number served.
 *
 * <h3>Properties</h3>
 * Safety: a fork is used only by its unique token holder. Deadlock-free: waiting always goes from a fork to a
 * strictly greater one (resource ordering) because a fork {@code hi} is protected only once {@code lo} is held.
 * Fairness: requests are served in (Lamport ts, id) order per fork.
 *
 * <h3>Concurrency rules</h3>
 * All state is guarded by ONE lock. Decisions are made under the lock; messages are sent AFTER leaving it,
 * by a separate executor (never an HTTP call under the lock: two peers would block each other).
 */
public final class TokenNode implements ForkAccess, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(TokenNode.class);

    private enum Phase { NONE, LO, HI, EATING }
    private record Req(long seq, long ts) { }
    private record Transfer(int to, TokenMsg msg) { }

    private final class Fork {
        boolean holding;                       // true = token here AND usable (not being handed over)
        long version;                          // last token version seen
        Map<Integer, Long> granted = new HashMap<>();
        final Map<Integer, Req> known = new HashMap<>(); // latest request known for each philosopher
        long mySeq;
        Transfer inTransit;                    // token sent, not yet acknowledged: must not be used or re-granted
    }

    private final int id;
    private final Transport transport;
    private final LamportClock clock = new LamportClock();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final Fork[] forks;
    private final ExecutorService sender = Executors.newCachedThreadPool(r -> { Thread t = new Thread(r, "token-sender-" + id()); t.setDaemon(true); return t; });
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> { Thread t = new Thread(r, "token-timer"); t.setDaemon(true); return t; });
    private Phase phase = Phase.NONE;
    private int lo = -1, hi = -1;

    public TokenNode(int id, int forkCount, Transport transport, long retransmitMs) {
        this.id = id; this.transport = transport;
        forks = new Fork[forkCount];
        for (int f = 0; f < forkCount; f++) { forks[f] = new Fork(); forks[f].holding = (f == id); }
        timer.scheduleWithFixedDelay(this::tick, retransmitMs, retransmitMs, TimeUnit.MILLISECONDS);
    }

    private int id() { return id; }

    // ------------------------------------------------------------------ philosopher side (ForkAccess)

    @Override
    public void acquire(int a, int b) throws InterruptedException {
        int l = Math.min(a, b), h = Math.max(a, b);
        if (l == h) throw new IllegalArgumentException("a philosopher needs two different forks");
        lock.lock();
        try {
            if (phase != Phase.NONE) throw new IllegalStateException("philosopher already acquiring");
            lo = l; hi = h; phase = Phase.LO;
        } finally { lock.unlock(); }
        try {
            obtain(l);
            setPhase(Phase.HI);  // from now on hi is protected too
            obtain(h);
            setPhase(Phase.EATING);
        } catch (InterruptedException | RuntimeException e) {
            cancel();
            throw e;
        }
    }

    private void setPhase(Phase p) { lock.lock(); try { phase = p; } finally { lock.unlock(); } }

    private void obtain(int f) throws InterruptedException {
        Fork fk = forks[f];
        RequestMsg request = null;
        lock.lock();
        try {
            if (!fk.holding) {
                fk.mySeq++;
                Req r = new Req(fk.mySeq, clock.tick());
                fk.known.put(id, r);
                request = new RequestMsg(f, id, r.seq, r.ts);
            }
        } finally { lock.unlock(); }
        if (request != null) broadcast(request);
        lock.lock();
        try {
            while (!fk.holding) changed.await(); // woken by onToken; tick() re-sends the request if nothing comes
        } finally { lock.unlock(); }
    }

    @Override
    public void release(int a, int b) {
        Transfer t1, t2;
        lock.lock();
        try {
            int l = lo, h = hi;
            phase = Phase.NONE; lo = -1; hi = -1;
            t1 = l >= 0 ? maybeGrant(l) : null;
            t2 = h >= 0 ? maybeGrant(h) : null;
            changed.signalAll();
        } finally { lock.unlock(); }
        dispatch(t1); dispatch(t2);
    }

    private void cancel() {
        Transfer t1, t2;
        lock.lock();
        try {
            int l = lo, h = hi;
            phase = Phase.NONE; lo = -1; hi = -1;
            t1 = l >= 0 ? maybeGrant(l) : null;
            t2 = h >= 0 ? maybeGrant(h) : null;
        } finally { lock.unlock(); }
        dispatch(t1); dispatch(t2);
    }

    // ------------------------------------------------------------------ network side (called by the HTTP layer)

    /** A request from another philosopher arrives. */
    public void onRequest(RequestMsg m) {
        Transfer t;
        lock.lock();
        try {
            clock.update(m.ts());                      // Lamport rule: later requests get a larger timestamp
            Fork fk = forks[m.fork()];
            Req old = fk.known.get(m.from());
            if (old == null || old.seq < m.seq()) fk.known.put(m.from(), new Req(m.seq(), m.ts()));
            t = maybeGrant(m.fork());
        } finally { lock.unlock(); }
        dispatch(t);
    }

    /** A token arrives. Idempotent: a token already seen (same or older version) is acknowledged and ignored. */
    public void onToken(TokenMsg m) {
        Transfer t;
        lock.lock();
        try {
            Fork fk = forks[m.fork()];
            if (m.version() <= fk.version) { log.debug("P{} duplicate token fork {} v{} ignored", id, m.fork(), m.version()); return; }
            fk.version = m.version();
            fk.granted = new HashMap<>(m.granted());
            fk.inTransit = null;
            fk.holding = true;
            log.info("P{} received token of fork {} (v{}) from P{}", id, m.fork(), m.version(), m.from());
            changed.signalAll();
            t = maybeGrant(m.fork());                  // we may not need it: pass it on immediately
        } finally { lock.unlock(); }
        dispatch(t);
    }

    // ------------------------------------------------------------------ core rule (call with the lock held)

    /** Fork f is protected = we are going to use it in the current meal and must not give it away. */
    private boolean isProtected(int f) {
        return switch (phase) {
            case NONE -> false;
            case LO -> f == lo;                         // hi is NOT protected before lo is held (breaks circular wait)
            case HI, EATING -> f == lo || f == hi;
        };
    }

    /** If we hold fork f, do not need it, and somebody waits: hands the token to the best request. */
    private Transfer maybeGrant(int f) {
        Fork fk = forks[f];
        if (!fk.holding || isProtected(f)) return null;
        int best = -1; Req bestReq = null;
        for (Map.Entry<Integer, Req> e : fk.known.entrySet()) {
            int proc = e.getKey(); Req r = e.getValue();
            if (proc == id || r.seq <= fk.granted.getOrDefault(proc, 0L)) continue; // me, or already served
            if (bestReq == null || r.ts < bestReq.ts || (r.ts == bestReq.ts && proc < best)) { best = proc; bestReq = r; }
        }
        if (bestReq == null) return null;
        fk.granted.put(best, bestReq.seq);
        fk.version++;
        fk.holding = false;
        TokenMsg msg = new TokenMsg(f, id, fk.version, new HashMap<>(fk.granted));
        fk.inTransit = new Transfer(best, msg);
        log.info("P{} grants fork {} to P{} (request ts={}, v{})", id, f, best, bestReq.ts, fk.version);
        return fk.inTransit;
    }

    // ------------------------------------------------------------------ sending (never under the lock)

    private void broadcast(RequestMsg m) {
        for (int p = 0; p < forks.length; p++) {
            if (p == id) continue;
            int peer = p;
            sender.execute(() -> {
                try { transport.sendRequest(peer, m); }
                catch (Exception e) { log.debug("P{} request to P{} lost: {}", id, peer, e.toString()); } // tick() will resend
            });
        }
    }

    private void dispatch(Transfer t) {
        if (t == null) return;
        sender.execute(() -> {
            try {
                transport.sendToken(t.to, t.msg);
                lock.lock();
                try { Fork fk = forks[t.msg.fork()]; if (fk.inTransit == t) fk.inTransit = null; } // acknowledged
                finally { lock.unlock(); }
            } catch (Exception e) {
                log.warn("P{} token of fork {} to P{} not acknowledged ({}): will retry", id, t.msg.fork(), t.to, e.toString());
            }
        });
    }

    /** Periodic: re-send un-acknowledged tokens (same version) and un-answered requests, and serve any forgotten request. */
    void tick() {
        Transfer[] retry = new Transfer[forks.length];
        RequestMsg[] resend = new RequestMsg[2];
        lock.lock();
        try {
            for (int f = 0; f < forks.length; f++) {
                Fork fk = forks[f];
                retry[f] = fk.inTransit != null ? fk.inTransit : maybeGrant(f);
            }
            if (phase == Phase.LO || phase == Phase.HI) {
                int waiting = phase == Phase.LO ? lo : hi;
                Fork fk = forks[waiting];
                Req r = fk.known.get(id);
                if (!fk.holding && r != null) resend[0] = new RequestMsg(waiting, id, r.seq, r.ts);
            }
        } finally { lock.unlock(); }
        for (Transfer t : retry) dispatch(t);
        if (resend[0] != null) broadcast(resend[0]);
    }

    // ------------------------------------------------------------------ observation (tests, /status)

    public boolean holds(int fork) { lock.lock(); try { return forks[fork].holding; } finally { lock.unlock(); } }

    /** True if the token is here or in transit FROM here (not yet acknowledged). */
    public boolean ownsOrSending(int fork) { lock.lock(); try { return forks[fork].holding || forks[fork].inTransit != null; } finally { lock.unlock(); } }

    @Override public void close() { timer.shutdownNow(); sender.shutdownNow(); }
}
