package es.ulpgc.bigdata.searchengine.discovery;

import es.ulpgc.bigdata.searchengine.WorkerSettings;
import es.ulpgc.bigdata.searchengine.web.Server;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Registers the worker's search endpoint in Consul when it starts and removes it when it stops.
 * Consul calls GET /internal/ready every second: only the instances whose check passes go into
 * the nginx upstream (consul-template rewrites it). If the worker dies without deregistering, the
 * check fails and it leaves the pool the same way; after 10 minutes critical Consul forgets it.
 */
public class ConsulRegistrar {
    private static final Logger log = LoggerFactory.getLogger(ConsulRegistrar.class);
    public static final String SERVICE = "search";

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final WorkerSettings s;

    public ConsulRegistrar(WorkerSettings settings) {
        this.s = settings;
    }

    public boolean enabled() {
        return !s.consulUrl().isBlank();
    }

    public void register() {
        if (!enabled()) return;
        Map<String, Object> check = new LinkedHashMap<>();
        check.put("Name", "ready");
        check.put("HTTP", "http://" + s.host() + ":" + s.port() + "/internal/ready");
        check.put("Interval", "1s");
        check.put("Timeout", "1s");
        check.put("DeregisterCriticalServiceAfter", "10m");

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("ID", s.workerId());
        body.put("Name", SERVICE);
        body.put("Address", s.host());
        body.put("Port", s.port());
        body.put("Tags", List.of(s.design(), s.node()));
        body.put("Meta", Map.of("worker", s.workerId(), "node", s.node(), "design", s.design()));
        body.put("Check", check);
        // retried for a while: Consul may still be starting when the workers come up
        for (int attempt = 1; attempt <= 30; attempt++) {
            try {
                int status = put("/v1/agent/service/register", Server.GSON.toJson(body));
                if (status == 200) {
                    log.info("registered in Consul as {} ({})", s.workerId(), s.consulUrl());
                    return;
                }
                log.warn("Consul answered {} to the registration", status);
            } catch (Exception e) {
                log.warn("cannot reach Consul at {} ({}), attempt {}", s.consulUrl(), e.toString(), attempt);
            }
            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    public void deregister() {
        if (!enabled()) return;
        try {
            put("/v1/agent/service/deregister/" + s.workerId(), "");
            log.info("deregistered from Consul");
        } catch (Exception e) {
            log.warn("cannot deregister from Consul: {}", e.toString());
        }
    }

    private int put(String path, String json) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(s.consulUrl().replaceAll("/$", "") + path))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(json)).build();
        return http.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
