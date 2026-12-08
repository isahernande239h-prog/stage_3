package es.ulpgc.bigdata.searchengine;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Everything a worker reads from its configuration (environment variables, -D properties or
 * application.properties, see {@link Config}). The same jar runs on every node: only this changes.
 */
public record WorkerSettings(
        String workerId,
        String node,
        String host,
        int port,
        String design,
        Set<String> roles,
        Path dataDir,
        String clusterName,
        List<String> clusterMembers,
        int hazelcastPort,
        int backupCount,
        int heartbeatTimeoutSeconds,
        String gutenbergUrl,
        long crawlIntervalMs,
        int crawlThreads,
        int indexThreads,
        long leaseMs,
        int maxAttempts,
        int readyMaxLag,
        boolean keepLocalCopy,
        String consulUrl,
        int httpThreads) {

    public static final String REPLICATED = "replicated";   // design A: full local copy of the index
    public static final String SHARED = "shared";           // design B: index partitioned in Hazelcast
    public static final Set<String> ALL_ROLES = Set.of("crawl", "index", "search");

    public static WorkerSettings from(Config c) {
        String node = c.get("node.name", hostname());
        int port = c.getInt("port", 8081);
        String workerId = c.get("worker.id", node + "-" + port);
        String design = c.get("design", REPLICATED).toLowerCase();
        if (!design.equals(REPLICATED) && !design.equals(SHARED)) {
            throw new IllegalArgumentException("DESIGN must be '" + REPLICATED + "' or '" + SHARED + "', not " + design);
        }
        return new WorkerSettings(
                workerId,
                node,
                c.get("public.host", "127.0.0.1"),
                port,
                design,
                parseRoles(c.get("roles", "crawl,index,search")),
                Path.of(c.get("data.dir", "data/" + workerId)),
                c.get("cluster.name", "search-engine"),
                c.getList("cluster.members", "127.0.0.1"),
                c.getInt("hz.port", 5701),
                c.getInt("backup.count", 1),
                c.getInt("hz.heartbeat.timeout", 10),
                c.get("gutenberg.base.url", "https://www.gutenberg.org"),
                c.getLong("crawl.min.interval.ms", 1000),
                c.getInt("crawl.threads", 2),
                c.getInt("index.threads", 2),
                c.getLong("lease.seconds", 60) * 1000,
                c.getInt("max.attempts", 3),
                c.getInt("ready.max.lag", 25),
                Boolean.parseBoolean(c.get("keep.local.copy", "true")),
                c.get("consul.url", ""),
                c.getInt("http.max.threads", 0));
    }

    public static Set<String> parseRoles(String raw) {
        Set<String> roles = new LinkedHashSet<>();
        for (String r : raw.split(",")) {
            String role = r.trim().toLowerCase();
            if (role.isEmpty() || role.equals("none")) continue;
            if (role.equals("all")) {
                roles.addAll(List.of("crawl", "index", "search"));
                continue;
            }
            if (!ALL_ROLES.contains(role)) throw new IllegalArgumentException("unknown role: " + role);
            roles.add(role);
        }
        return roles;
    }

    private static String hostname() {
        try {
            String name = InetAddress.getLocalHost().getHostName();
            int dot = name.indexOf('.');
            return dot > 0 ? name.substring(0, dot) : name;
        } catch (UnknownHostException e) {
            return "node";
        }
    }
}
