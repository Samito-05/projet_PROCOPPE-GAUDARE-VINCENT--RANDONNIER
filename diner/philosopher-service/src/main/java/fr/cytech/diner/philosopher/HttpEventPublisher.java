package fr.cytech.diner.philosopher;

import fr.cytech.diner.common.PhilosopherEvent;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

/**
 * Events go through a single-thread queue: sending is asynchronous (the monitor being slow or down must
 * never slow the philosopher or the protocol) and the order of a philosopher's events is preserved.
 */
public class HttpEventPublisher implements EventPublisher {
    private static final Logger log = LoggerFactory.getLogger(HttpEventPublisher.class);
    private final RestClient http;
    private final ExecutorService queue = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "event-publisher"); t.setDaemon(true); return t;
    });

    public HttpEventPublisher(String monitorUrl, int timeoutMs) {
        var factory = new JdkClientHttpRequestFactory();
        factory.setReadTimeout(Duration.ofMillis(timeoutMs));
        this.http = RestClient.builder().baseUrl(monitorUrl).requestFactory(factory).build();
    }

    @Override public void publish(PhilosopherEvent e) {
        queue.execute(() -> {
            try { http.post().uri("/events").body(e).retrieve().toBodilessEntity(); }
            catch (Exception ex) { log.warn("monitor unreachable, event dropped: {} {}", e.type(), ex.getMessage()); }
        });
    }
}
