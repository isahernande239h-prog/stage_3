package es.ulpgc.bigdata.searchengine.cluster;

import com.hazelcast.cluster.Member;
import com.hazelcast.collection.IQueue;
import com.hazelcast.config.Config;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.config.PartitionGroupConfig;
import com.hazelcast.config.QueueConfig;
import com.hazelcast.config.TcpIpConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.IMap;
import com.hazelcast.map.LocalMapStats;
import com.hazelcast.partition.Partition;
import es.ulpgc.bigdata.searchengine.WorkerSettings;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The worker's Hazelcast member. All the shared state of the cluster lives here, in maps
 * partitioned by key (271 partitions) with BACKUP_COUNT synchronous backups on other members.
 * Every per-book map uses the book id as key, so the task, the document and the index update
 * of a book end up in the same partition (and on the same member).
 */
public final class ClusterNode implements AutoCloseable {
    public static final String TASKS = "tasks";
    public static final String DOCUMENTS = "documents";
    public static final String PUBLISHED = "published";
    public static final String UPDATES = "index-updates";    // design A
    public static final String POSTINGS = "postings";        // design B
    public static final String CATALOG = "catalog";          // design B (replicated map)
    public static final String COUNTERS = "counters";
    public static final String REPLICA_PROGRESS = "replica-progress";   // design A
    public static final String CRAWL_QUEUE = "crawl-queue";
    public static final String INDEX_QUEUE = "index-queue";
    static final List<String> MAPS = List.of(TASKS, DOCUMENTS, PUBLISHED, UPDATES, POSTINGS, COUNTERS, REPLICA_PROGRESS);

    private final HazelcastInstance hz;
    private final WorkerSettings settings;
    private final String incarnation;

    private ClusterNode(HazelcastInstance hz, WorkerSettings settings, String incarnation) {
        this.hz = hz;
        this.settings = settings;
        this.incarnation = incarnation;
    }

    public static ClusterNode start(WorkerSettings s) {
        String incarnation = s.workerId() + "@" + Long.toString(System.currentTimeMillis(), 36);
        return new ClusterNode(Hazelcast.newHazelcastInstance(config(s, incarnation)), s, incarnation);
    }

    static Config config(WorkerSettings s, String incarnation) {
        Config c = new Config();
        c.setClusterName(s.clusterName() + "-" + s.design());   // the two designs never mix
        c.setInstanceName(s.workerId());
        c.setProperty("hazelcast.logging.type", "slf4j");
        c.setProperty("hazelcast.phone.home.enabled", "false");
        c.setProperty("hazelcast.heartbeat.interval.seconds", "1");
        c.setProperty("hazelcast.max.no.heartbeat.seconds", String.valueOf(s.heartbeatTimeoutSeconds()));
        // on SIGTERM the member hands its partitions over before leaving; kill -9 obviously can't
        c.setProperty("hazelcast.shutdownhook.policy", "GRACEFUL");

        NetworkConfig net = c.getNetworkConfig();
        net.setPort(s.hazelcastPort()).setPortAutoIncrement(true).setPortCount(20);
        // bind to the address the other nodes know us by (the lab machines may have several NICs)
        net.getInterfaces().setEnabled(true).addInterface(s.host());
        JoinConfig join = net.getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        TcpIpConfig tcp = join.getTcpIpConfig().setEnabled(true);
        s.clusterMembers().forEach(tcp::addMember);

        // with several machines a backup never goes to the machine of its primary, so switching off a
        // whole machine (all its workers at once) loses nothing. On one machine there is only one group.
        if (s.clusterMembers().stream().map(m -> m.split(":")[0]).distinct().count() > 1) {
            c.getPartitionGroupConfig().setEnabled(true).setGroupType(PartitionGroupConfig.MemberGroupType.HOST_AWARE);
        }
        for (String name : MAPS) c.addMapConfig(new MapConfig(name).setBackupCount(s.backupCount()));
        c.addQueueConfig(new QueueConfig(CRAWL_QUEUE).setBackupCount(s.backupCount()));
        c.addQueueConfig(new QueueConfig(INDEX_QUEUE).setBackupCount(s.backupCount()));

        c.getMemberAttributeConfig().setAttribute("worker", s.workerId());
        c.getMemberAttributeConfig().setAttribute("incarnation", incarnation);
        c.getMemberAttributeConfig().setAttribute("node", s.node());
        c.getMemberAttributeConfig().setAttribute("http", s.host() + ":" + s.port());
        return c;
    }

    public HazelcastInstance hz() {
        return hz;
    }

    public IMap<Integer, Task> tasks() {
        return hz.getMap(TASKS);
    }

    public IMap<Integer, Document> documents() {
        return hz.getMap(DOCUMENTS);
    }

    /** book id -> version of its last published index update (both designs). */
    public IMap<Integer, Long> published() {
        return hz.getMap(PUBLISHED);
    }

    public IQueue<Integer> crawlQueue() {
        return hz.getQueue(CRAWL_QUEUE);
    }

    public IQueue<Integer> indexQueue() {
        return hz.getQueue(INDEX_QUEUE);
    }

    /** Cluster-wide index version. The increment runs on the owner of the key, so it's atomic. */
    public long nextVersion() {
        IMap<String, Long> counters = hz.getMap(COUNTERS);
        return counters.executeOnKey("index-version", new Increment());
    }

    static final class Increment implements EntryProcessor<String, Long, Long> {
        @Override
        public Long process(Map.Entry<String, Long> entry) {
            long next = (entry.getValue() == null ? 0 : entry.getValue()) + 1;
            entry.setValue(next);
            return next;
        }
    }

    /** Worker ids of the members that are in the cluster right now. */
    /** Owners (worker id + process start) of the members that are in the cluster now. */
    public Set<String> aliveOwners() {
        Set<String> ids = new LinkedHashSet<>();
        for (Member m : hz.getCluster().getMembers()) ids.add(m.getAttribute("incarnation"));
        return ids;
    }

    /** Worker ids of the members that are in the cluster now. */
    public Set<String> aliveWorkerIds() {
        Set<String> ids = new LinkedHashSet<>();
        for (Member m : hz.getCluster().getMembers()) ids.add(m.getAttribute("worker"));
        return ids;
    }

    /** This process as a task owner: the worker id plus when it started. */
    public String incarnation() {
        return incarnation;
    }

    public List<Map<String, Object>> members() {
        List<Map<String, Object>> list = new ArrayList<>();
        for (Member m : hz.getCluster().getMembers()) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("worker", m.getAttribute("worker"));
            row.put("node", m.getAttribute("node"));
            row.put("http", m.getAttribute("http"));
            row.put("hazelcast", m.getAddress().toString());
            row.put("local", m.localMember());
            list.add(row);
        }
        return list;
    }

    /** What this member stores: owned and backup entries of each map, and the partitions it owns. */
    public Map<String, Object> placement() {
        Map<String, Object> maps = new LinkedHashMap<>();
        for (String name : MAPS) {
            LocalMapStats st = hz.getMap(name).getLocalMapStats();
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("owned_entries", st.getOwnedEntryCount());
            row.put("backup_entries", st.getBackupEntryCount());
            row.put("owned_MB", round(st.getOwnedEntryMemoryCost() / 1e6));
            row.put("backup_MB", round(st.getBackupEntryMemoryCost() / 1e6));
            maps.put(name, row);
        }
        List<Integer> owned = new ArrayList<>();
        Member me = hz.getCluster().getLocalMember();
        for (Partition p : hz.getPartitionService().getPartitions()) {
            if (me.equals(p.getOwner())) owned.add(p.getPartitionId());
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("worker", settings.workerId());
        body.put("backup_count", settings.backupCount());
        body.put("backups_on", hz.getConfig().getPartitionGroupConfig().isEnabled() ? "another machine" : "another member");
        body.put("partitions_owned", owned.size());
        body.put("partition_ids", owned);
        body.put("cluster_safe", hz.getPartitionService().isClusterSafe());
        body.put("maps", maps);
        return body;
    }

    public boolean running() {
        return hz.getLifecycleService().isRunning();
    }

    @Override
    public void close() {
        if (running()) hz.shutdown();
    }

    private static double round(double v) {
        return Math.round(v * 100) / 100.0;
    }
}
