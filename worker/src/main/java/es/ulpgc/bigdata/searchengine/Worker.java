package es.ulpgc.bigdata.searchengine;

import es.ulpgc.bigdata.searchengine.cluster.ClusterNode;
import es.ulpgc.bigdata.searchengine.cluster.TaskBoard;
import es.ulpgc.bigdata.searchengine.crawl.Crawler;
import es.ulpgc.bigdata.searchengine.crawl.GutenbergClient;
import es.ulpgc.bigdata.searchengine.crawl.LocalDatalake;
import es.ulpgc.bigdata.searchengine.discovery.ConsulRegistrar;
import es.ulpgc.bigdata.searchengine.index.IndexBackend;
import es.ulpgc.bigdata.searchengine.index.Indexer;
import es.ulpgc.bigdata.searchengine.index.ReplicatedIndex;
import es.ulpgc.bigdata.searchengine.index.SharedIndex;
import es.ulpgc.bigdata.searchengine.search.SearchService;
import es.ulpgc.bigdata.searchengine.web.Routes;
import io.javalin.Javalin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * One application worker. Every worker has the code of the three tasks (crawl, index, search);
 * which ones it runs depends on its roles, which come from ROLES at start-up and can be changed
 * at runtime with PUT /internal/roles. The worker is also a Hazelcast member, so it stores part
 * of the shared state whatever its roles are.
 */
public class Worker implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(Worker.class);

    private final WorkerSettings settings;
    private final Activity activity;
    private final ClusterNode cluster;
    private final TaskBoard board;
    private final IndexBackend index;
    private final Crawler crawler;
    private final Indexer indexer;
    private final SearchService search;
    private final ConsulRegistrar consul;
    private final ScheduledExecutorService maintenance = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "reaper");
        t.setDaemon(true);
        return t;
    });
    private final Instant started = Instant.now();
    private volatile Set<String> roles = Set.of();
    private Javalin app;

    private Worker(WorkerSettings s) throws Exception {
        this.settings = s;
        this.activity = new Activity(s.workerId(), s.node(), s.dataDir());
        this.cluster = ClusterNode.start(s);
        this.board = new TaskBoard(cluster, s.workerId(), s.leaseMs(), s.maxAttempts());
        this.index = s.design().equals(WorkerSettings.REPLICATED)
                ? new ReplicatedIndex(cluster, s) : new SharedIndex(cluster, s);
        this.crawler = new Crawler(cluster, board, new GutenbergClient(s.gutenbergUrl(), s.crawlIntervalMs()),
                s.keepLocalCopy() ? new LocalDatalake(s.dataDir()) : null, activity, s.workerId(), s.crawlThreads());
        this.indexer = new Indexer(cluster, board, index, activity, s.workerId(), s.indexThreads());
        this.search = new SearchService(index);
        this.consul = new ConsulRegistrar(s);
    }

    public static Worker start(WorkerSettings s) throws Exception {
        Worker w = new Worker(s);
        w.crawler.restoreLocalCopy();
        w.maintenance.scheduleWithFixedDelay(w::reap, 2, 2, TimeUnit.SECONDS);
        w.setRoles(s.roles());
        w.app = Routes.create(w);
        w.app.start(s.port());
        log.info("worker {} on {}:{} (node {}, design {}, roles {})", s.workerId(), s.host(), w.app.port(),
                s.node(), s.design(), w.roles);
        Thread reg = new Thread(w.consul::register, "consul-register");
        reg.setDaemon(true);
        reg.start();
        return w;
    }

    private void reap() {
        try {
            if (cluster.running()) board.reap();
        } catch (Exception e) {
            log.debug("reaper: {}", e.toString());
        }
    }

    /** Switches roles on and off without restarting the worker. */
    public synchronized Set<String> setRoles(Set<String> next) {
        if (next.contains("crawl")) crawler.start();
        else crawler.stop();
        if (next.contains("index")) indexer.start();
        else indexer.stop();
        if (next.contains("search")) index.startServing();
        else index.stopServing();
        Set<String> ordered = new LinkedHashSet<>();
        for (String r : new String[]{"crawl", "index", "search"}) if (next.contains(r)) ordered.add(r);
        roles = Collections.unmodifiableSet(ordered);
        log.info("roles of {} are now {}", settings.workerId(), roles);
        return roles;
    }

    public Set<String> roles() {
        return roles;
    }

    public IndexBackend.Readiness readiness() {
        if (!roles.contains("search")) {
            return new IndexBackend.Readiness(false, "search role is off", Map.of());
        }
        return index.readiness();
    }

    public Map<String, Object> status() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("worker", settings.workerId());
        body.put("node", settings.node());
        body.put("address", settings.host() + ":" + port());
        body.put("design", settings.design());
        body.put("roles", roles);
        Map<String, Object> threads = new LinkedHashMap<>();
        threads.put("crawl", crawler.threads());
        threads.put("index", indexer.threads());
        threads.put("http_max", settings.httpThreads() > 0 ? settings.httpThreads() : 250);   // Javalin default 8-250
        body.put("threads", threads);
        body.put("heap_max_MB", Runtime.getRuntime().maxMemory() / (1024 * 1024));
        body.put("started_at", started.toString());
        body.put("pid", ProcessHandle.current().pid());
        body.put("done", activity.counters());
        body.put("ready", readiness().ready());
        body.put("index", index.status());
        body.put("cluster_members", cluster.members());
        return body;
    }

    public int port() {
        return app == null ? settings.port() : app.port();
    }

    public WorkerSettings settings() {
        return settings;
    }

    public Activity activity() {
        return activity;
    }

    public ClusterNode cluster() {
        return cluster;
    }

    public TaskBoard board() {
        return board;
    }

    public SearchService search() {
        return search;
    }

    public IndexBackend index() {
        return index;
    }

    /** Orderly stop: leave the routing pool first, finish the running steps, then leave the cluster. */
    @Override
    public void close() {
        log.info("stopping worker {}", settings.workerId());
        consul.deregister();
        maintenance.shutdownNow();
        crawler.stop();
        indexer.stop();
        index.close();
        if (app != null) app.stop();
        cluster.close();
        activity.close();
    }

    /** Leaves at once, without any of the above (used by the tests to simulate a crash). */
    public void crash() {
        maintenance.shutdownNow();
        cluster.hz().getLifecycleService().terminate();
        if (app != null) app.stop();
    }
}
