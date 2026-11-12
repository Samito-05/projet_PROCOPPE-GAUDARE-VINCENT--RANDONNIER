package fr.cytech.diner.monitor;

import fr.cytech.diner.common.EventType;
import fr.cytech.diner.common.PhilosopherEvent;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.springframework.stereotype.Component;

/**
 * Rebuilds the state of the dinner from the events received.
 *
 * Ordering: the clocks are LOCAL to each philosopher, so only the events of one philosopher are
 * totally ordered. Mutual exclusion is checked on physical time intervals [EATING, DONE] per fork
 * (valid because all containers share the host clock in our demo).
 */
@Component
public class MonitorStore {
    private static final int MAX_EVENTS = 300;

    public record PhilosopherView(int id, String state, long clock, int meals, List<Integer> forks) { }
    public record Violation(int fork, int philosopherA, int philosopherB) { }
    private record Interval(int philosopher, long start, Long end) { }
    private static final class Mutable {
        String state = "THINKING"; long clock, bootId; int meals; List<Integer> forks = List.of();
    }

    private final Map<Integer, Mutable> philosophers = new TreeMap<>();
    private final Map<Integer, List<Interval>> intervals = new TreeMap<>();
    private final Deque<PhilosopherEvent> recent = new ArrayDeque<>();
    private final List<Violation> violations = new ArrayList<>();
    private long totalEvents;

    public synchronized void accept(PhilosopherEvent e) {
        // Events come from the network: a malformed one would break every later snapshot (NPE on forks).
        if (e == null || e.type() == null || e.forks() == null || e.forks().stream().anyMatch(java.util.Objects::isNull)) return;
        totalEvents++;
        recent.addFirst(e);
        if (recent.size() > MAX_EVENTS) recent.removeLast();
        Mutable p = philosophers.computeIfAbsent(e.philosopherId(), k -> new Mutable());
        if (p.bootId != e.bootId()) {
            // The philosopher restarted: its clock starts again at 1, and a meal cut by the crash will never get its DONE.
            p.bootId = e.bootId();
            p.clock = 0;
            intervals.values().forEach(l -> l.removeIf(it -> it.philosopher == e.philosopherId() && it.end == null));
        }
        if (e.clock() <= p.clock) return; // duplicate or late event of the same philosopher: ignore for the state
        p.clock = e.clock();
        p.forks = e.forks();
        switch (e.type()) {
            case HUNGRY -> p.state = "HUNGRY";
            case EATING -> { p.state = "EATING"; startEating(e); }
            case DONE -> { p.state = "THINKING"; p.meals++; stopEating(e); }
        }
    }

    private void startEating(PhilosopherEvent e) {
        for (int f : e.forks()) {
            List<Interval> list = intervals.computeIfAbsent(f, k -> new ArrayList<>());
            Interval mine = new Interval(e.philosopherId(), e.wallTimeMs(), null);
            list.add(mine); // checked only when closed: a still-open interval may just be a late DONE
            if (list.size() > 200) list.remove(0);
        }
    }

    private void stopEating(PhilosopherEvent e) {
        for (int f : e.forks()) {
            List<Interval> list = intervals.computeIfAbsent(f, k -> new ArrayList<>());
            for (int i = list.size() - 1; i >= 0; i--) {
                Interval it = list.get(i);
                if (it.philosopher == e.philosopherId() && it.end == null) {
                    Interval closed = new Interval(it.philosopher, it.start, e.wallTimeMs());
                    list.set(i, closed);
                    check(f, closed, list);
                    break;
                }
            }
        }
    }

    /** Two intervals of different philosophers on the same fork must not overlap. */
    private void check(int fork, Interval a, List<Interval> list) {
        for (Interval b : list) {
            if (b.philosopher == a.philosopher) continue;
            boolean overlap = a.start < (b.end == null ? Long.MAX_VALUE : b.end)
                    && b.start < (a.end == null ? Long.MAX_VALUE : a.end);
            if (overlap) {
                Violation v = new Violation(fork, Math.min(a.philosopher, b.philosopher), Math.max(a.philosopher, b.philosopher));
                if (!violations.contains(v)) violations.add(v);
            }
        }
    }

    public synchronized Map<String, Object> snapshot() {
        List<PhilosopherView> views = new ArrayList<>();
        philosophers.forEach((id, p) -> views.add(new PhilosopherView(id, p.state, p.clock, p.meals, p.forks)));
        Map<Integer, Integer> holders = new TreeMap<>();
        philosophers.forEach((id, p) -> { if (p.state.equals("EATING")) p.forks.forEach(f -> holders.put(f, id)); });
        return Map.of("philosophers", views, "forkHolders", holders, "violations", List.copyOf(violations),
                "recent", List.copyOf(recent), "totalEvents", totalEvents);
    }

    public synchronized void reset() {
        philosophers.clear(); intervals.clear(); recent.clear(); violations.clear(); totalEvents = 0;
    }

    /** Used by tests. */
    public synchronized List<Violation> violations() { return List.copyOf(violations); }
    public synchronized EventType lastType(int philosopher) {
        return recent.stream().filter(e -> e.philosopherId() == philosopher).map(PhilosopherEvent::type).findFirst().orElse(null);
    }
}
