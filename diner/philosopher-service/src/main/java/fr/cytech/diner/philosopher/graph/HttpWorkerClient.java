package fr.cytech.diner.philosopher.graph;

import java.time.Duration;
import java.util.Map;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

public class HttpWorkerClient implements WorkerClient {
    private final RestClient http;
    private final String url;

    public HttpWorkerClient(String url, int timeoutMs) {
        var f = new JdkClientHttpRequestFactory();
        f.setReadTimeout(Duration.ofMillis(timeoutMs));
        this.http = RestClient.builder().baseUrl(url).requestFactory(f).build();
        this.url = url;
    }

    @Override public DegreeResult degrees(DegreeTask t) {
        return http.post().uri("/worker/degrees").body(t).retrieve().body(DegreeResult.class);
    }

    @Override public void load(String graphId, int partition, int[] edges) {
        http.post().uri("/worker/load/{g}/{p}", graphId, partition).body(edges).retrieve().toBodilessEntity();
    }

    @Override public int[] expand(String graphId, int partition, int[] nodes) {
        try {
            return http.post().uri("/worker/expand/{g}/{p}", graphId, partition).body(nodes).retrieve().body(int[].class);
        } catch (HttpClientErrorException e) {
            if (e.getStatusCode().isSameCodeAs(HttpStatusCode.valueOf(409))) throw new PartitionNotLoaded(graphId, partition);
            throw e;
        }
    }

    @Override public String toString() { return url; }
}
