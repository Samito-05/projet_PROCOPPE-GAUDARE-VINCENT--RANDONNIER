package fr.cytech.diner.philosopher;

import java.time.Duration;
import java.util.Map;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

public class HttpSupervisorClient implements SupervisorClient {
    private final RestClient http;

    public HttpSupervisorClient(String baseUrl, int timeoutMs) {
        var factory = new JdkClientHttpRequestFactory();
        factory.setReadTimeout(Duration.ofMillis(timeoutMs));
        this.http = RestClient.builder().baseUrl(baseUrl).requestFactory(factory).build();
    }

    @Override public boolean isFree(int fork) {
        Map<?, ?> r = http.get().uri("/fork/{i}", fork).retrieve().body(Map.class);
        return Boolean.TRUE.equals(r.get("free"));
    }

    @Override public boolean take(int fork, int p) {
        Map<?, ?> r = http.post().uri("/fork/{i}/take?philosopher={p}", fork, p).retrieve().body(Map.class);
        return Boolean.TRUE.equals(r.get("granted"));
    }

    @Override public boolean takeBoth(int a, int b, int p) {
        Map<?, ?> r = http.post().uri("/forks/take?a={a}&b={b}&philosopher={p}", a, b, p).retrieve().body(Map.class);
        return Boolean.TRUE.equals(r.get("granted"));
    }

    @Override public void release(int fork, int p) {
        http.post().uri("/fork/{i}/release?philosopher={p}", fork, p).retrieve().toBodilessEntity();
    }
}
