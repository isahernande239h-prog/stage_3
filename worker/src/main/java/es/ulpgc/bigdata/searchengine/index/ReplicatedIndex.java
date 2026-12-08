package es.ulpgc.bigdata.searchengine.index;

import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import es.ulpgc.bigdata.searchengine.WorkerSettings;
import es.ulpgc.bigdata.searchengine.cluster.ClusterNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Design A: complete local index copies.
 *
 * Publishing: the indexer stores the book's update in the "index-updates" map (partitioned, with
 * backups) and then registers its version in "published". That map is the publication log.
 * Distribution: every worker with the search role keeps a LocalReplica. A listener tells it about
 * new updates as they are published, and every 2 s it compares its copy with "published" and
 * fetches whatever is missing (that also covers the first start-up and events lost while the
 * node was cut off). A new worker therefore builds its copy on its own, without copying files.
 * Visibility: a book can be found on a worker once that worker has applied its update.
 * Readiness: the copy has been built, the sync is making progress, and the copy is not more than
 * READY_MAX_LAG books behind the most up-to-date copy of the cluster ("replica-progress" map).
 * It is compared with the other copies and not with "published", because during a big ingestion
 * every copy is behind the publication log for a while and they would all leave the pool at once.
 */
public class ReplicatedIndex implements IndexBackend {
    private static final Logger log = LoggerFactory.getLogger(ReplicatedIndex.class);
    static final long FULL_SYNC_MS = 2_000;
    static final long STALLED_MS = 15_000;
    static final int BATCH = 32;

    private final ClusterNode cluster;
    private final LocalReplica replica;
    private final int maxLag;
    private final IMap<Integer, BookUpdate> updates;
    private final IMap<String, Integer> progress;
    private final String workerId;
    private final LinkedBlockingQueue<Integer> pending = new LinkedBlockingQueue<>();

    private volatile boolean serving;
    private volatile boolean bootstrapped;
    private volatile long lastFullSync;
    private volatile long lastProgress;
    private volatile long appliedTotal;
    private Thread syncThread;
    private UUID listener;

    public ReplicatedIndex(ClusterNode cluster, WorkerSettings settings) {
        this.cluster = cluster;
        this.replica = new LocalReplica(settings.dataDir());
        this.maxLag = settings.readyMaxLag();
        this.updates = cluster.hz().getMap(ClusterNode.UPDATES);
        this.progress = cluster.hz().getMap(ClusterNode.REPLICA_PROGRESS);
        this.workerId = settings.workerId();
    }

    @Override
    public String design() {
        return WorkerSettings.REPLICATED;
    }

    @Override
    public void publish(BookUpdate update) {
        updates.set(update.bookId(), update);
        cluster.published().set(update.bookId(), update.version());
    }

    @Override
    public synchronized void startServing() {
        if (serving) return;
        serving = true;
        bootstrapped = false;
        lastProgress = System.currentTimeMillis();
        listener = updates.addEntryListener(new Listener(), false);
        syncThread = new Thread(this::syncLoop, "replica-sync");
        syncThread.setDaemon(true);
        syncThread.start();
    }

    @Override
    public synchronized void stopServing() {
        if (!serving) return;
        serving = false;
        try {
            if (listener != null) updates.removeEntryListener(listener);
            syncThread.join(10_000);
            progress.delete(workerId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            log.debug("stopping the sync: {}", e.toString());
        }
    }

    private class Listener implements EntryAddedListener<Integer, BookUpdate>, EntryUpdatedListener<Integer, BookUpdate> {
        @Override
        public void entryAdded(com.hazelcast.core.EntryEvent<Integer, BookUpdate> e) {
            pending.add(e.getKey());
        }

        @Override
        public void entryUpdated(com.hazelcast.core.EntryEvent<Integer, BookUpdate> e) {
            pending.add(e.getKey());
        }
    }

    private void syncLoop() {
        while (serving) {
            try {
                Integer first = pending.poll(200, TimeUnit.MILLISECONDS);
                if (first != null) {
                    List<Integer> batch = new ArrayList<>();
                    batch.add(first);
                    pending.drainTo(batch, BATCH - 1);
                    fetchAndApply(new TreeSet<>(batch));
                }
                if (!bootstrapped || System.currentTimeMillis() - lastFullSync > FULL_SYNC_MS) fullSync();
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                if (!cluster.running()) return;
                log.warn("replica sync: {}", e.toString());
                sleep(500);
            }
        }
    }

    /** Compares the local copy with the publication log and fetches what is missing or older. */
    private void fullSync() throws Exception {
        Map<Integer, Long> published = new HashMap<>(cluster.published());
        Set<Integer> missing = new TreeSet<>();
        Map<Integer, Long> local = replica.applied();
        published.forEach((id, version) -> {
            if (local.getOrDefault(id, -1L) < version) missing.add(id);
        });
        if (!missing.isEmpty()) {
            if (!bootstrapped) log.info("building the local copy: {} books to fetch", missing.size());
            List<Integer> ids = new ArrayList<>(missing);
            for (int i = 0; i < ids.size() && serving; i += BATCH) {
                fetchAndApply(new TreeSet<>(ids.subList(i, Math.min(ids.size(), i + BATCH))));
            }
        }
        if (!bootstrapped) log.info("local copy ready: {} books", replica.count());
        bootstrapped = true;
        lastFullSync = System.currentTimeMillis();
        reportProgress();
    }

    private void fetchAndApply(Set<Integer> ids) throws Exception {
        Map<Integer, BookUpdate> found = updates.getAll(ids);
        if (!found.isEmpty()) appliedTotal += replica.apply(new ArrayList<>(found.values()));
        reportProgress();
    }

    private void reportProgress() {
        lastProgress = System.currentTimeMillis();
        if (bootstrapped) progress.setAsync(workerId, replica.count());
    }

    /** Books that the most up-to-date copy of a live worker has and this one doesn't. */
    private int behindBest() {
        int mine = replica.count(), best = mine;
        Set<String> alive = cluster.aliveWorkerIds();
        for (Map.Entry<String, Integer> e : progress.entrySet()) {
            if (alive.contains(e.getKey())) best = Math.max(best, e.getValue());
        }
        return best - mine;
    }

    private int lag() {
        return Math.max(0, cluster.published().size() - replica.count());
    }

    @Override
    public Lookup lookup(List<String> terms) throws Exception {
        return replica.lookup(terms);
    }

    @Override
    public Map<Integer, BookInfo> books() throws Exception {
        return replica.books();
    }

    @Override
    public Readiness readiness() {
        Map<String, Object> d = new LinkedHashMap<>();
        d.put("books_local", replica.count());
        if (!serving) return new Readiness(false, "search role is off", d);
        if (!bootstrapped) return new Readiness(false, "building the local copy", d);
        d.put("lag_books", lag());
        int behind = behindBest();
        d.put("behind_best_copy", behind);
        long idle = System.currentTimeMillis() - lastProgress;
        d.put("last_progress_ms_ago", idle);
        if (idle > STALLED_MS) return new Readiness(false, "sync stalled", d);
        if (behind > maxLag) return new Readiness(false, "local copy is " + behind + " books behind the best copy", d);
        return new Readiness(true, "ok", d);
    }


    @Override
    public Map<String, Object> status() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("design", design());
        s.put("serving", serving);
        s.put("books_local", replica.count());
        s.put("max_version", replica.maxVersion());
        s.put("updates_applied", appliedTotal);
        s.put("local_index_MB", Math.round(replica.sizeBytes() / 1e4) / 100.0);
        return s;
    }

    @Override
    public void close() {
        stopServing();
        replica.close();
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
