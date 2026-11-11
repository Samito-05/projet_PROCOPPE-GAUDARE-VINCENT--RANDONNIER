package fr.cytech.diner.philosopher;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

/** Runs the philosopher: automatically in a loop, or one meal at a time on demand (tests, demos). */
@Service
public class PhilosopherService {
    private static final Logger log = LoggerFactory.getLogger(PhilosopherService.class);
    private final Philosopher philosopher;
    private final PhilosopherProperties props;
    private final AtomicBoolean busy = new AtomicBoolean();
    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "philosopher-loop"); t.setDaemon(true); return t;
    });

    public PhilosopherService(Philosopher philosopher, PhilosopherProperties props, io.micrometer.core.instrument.MeterRegistry metrics) {
        this.philosopher = philosopher; this.props = props;
        io.micrometer.core.instrument.Gauge.builder("philosopher.meals", philosopher, Philosopher::meals).register(metrics); // supervision: /actuator/prometheus
    }

    @EventListener(ApplicationReadyEvent.class)
    void startLoop() {
        if (!props.isAuto()) return;
        log.info("philosopher {} starts (mode {}, forks {})", props.getId(), props.getMode(), philosopher.forks());
        executor.execute(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                if (!runMeal()) sleepQuietly();
            }
        });
    }

    /** Starts one meal in the background. Returns false when a meal is already in progress. */
    public boolean dineAsync() {
        if (busy.get()) return false;
        executor.execute(this::runMeal);
        return true;
    }

    private boolean runMeal() {
        if (!busy.compareAndSet(false, true)) return false;
        try { philosopher.dineOnce(); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        catch (RuntimeException e) { log.error("meal failed: {}", e.toString()); }
        finally { busy.set(false); }
        return true;
    }

    private void sleepQuietly() {
        try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    public Philosopher philosopher() { return philosopher; }
}
