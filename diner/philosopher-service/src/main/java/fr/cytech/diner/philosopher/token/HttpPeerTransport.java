package fr.cytech.diner.philosopher.token;

import fr.cytech.diner.philosopher.FaultInjector;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

/** Philosophers talk to each other over HTTP. One short timeout per call. */
public class HttpPeerTransport implements Transport {
    private final List<RestClient> peers = new ArrayList<>();
    private final FaultInjector faults;

    public HttpPeerTransport(List<String> peerUrls, int timeoutMs, FaultInjector faults) {
        this.faults = faults;
        for (String url : peerUrls) {
            var f = new JdkClientHttpRequestFactory();
            f.setReadTimeout(Duration.ofMillis(timeoutMs));
            peers.add(RestClient.builder().baseUrl(url).requestFactory(f).build());
        }
    }

    @Override public void sendRequest(int to, RequestMsg m) {
        faults.apply();
        peers.get(to).post().uri("/peer/request").body(m).retrieve().toBodilessEntity();
    }

    @Override public void sendToken(int to, TokenMsg m) {
        faults.apply();
        peers.get(to).post().uri("/peer/token").body(m).retrieve().toBodilessEntity(); // 2xx = acknowledgement
    }
}
