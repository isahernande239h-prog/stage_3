package es.ulpgc.bigdata.searchengine.index;

import com.hazelcast.core.EntryEvent;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.PartitionService;
import com.hazelcast.replicatedmap.ReplicatedMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import es.ulpgc.bigdata.searchengine.WorkerSettings;
import es.ulpgc.bigdata.searchengine.cluster.ClusterNode;
import es.ulpgc.bigdata.searchengine.search.Ranker;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Design B: a distributed in-memory index.
 *
 * Postings: "postings" map, key = term. Hazelcast hashes the term to one of 271 partitions; each
 * partition has an owner member and BACKUP_COUNT backups on other members. A search fetches its
 * terms with getAll, which goes to the owners over the network.
 * Metadata: "catalog", a replicated map (a full copy on every member, so filters are local).
 * Publishing: postings first, then the catalog entry, then "published". A search only counts
 * books that are in the catalog, so a book that is half written is never visible.
 */
public class SharedIndex implements IndexBackend {
    private final ClusterNode cluster;
    private final int maxLag;
    private final IMap<String, Postings> postings;
    private final ReplicatedMap<Integer, BookInfo> catalog;
    private final PartitionService partitions;
    private final AtomicLong maxVersion = new AtomicLong();
    private volatile boolean serving;

    public SharedIndex(ClusterNode cluster, WorkerSettings settings) {
        this.cluster = cluster;
        this.maxLag = settings.readyMaxLag();
        this.postings = cluster.hz().getMap(ClusterNode.POSTINGS);
        this.catalog = cluster.hz().getReplicatedMap(ClusterNode.CATALOG);
        this.partitions = cluster.hz().getPartitionService();
        catalog.addEntryListener(new VersionTracker());
        catalog.values().forEach(b -> maxVersion.accumulateAndGet(b.version(), Math::max));
    }

    private class VersionTracker implements EntryAddedListener<Integer, BookInfo>, EntryUpdatedListener<Integer, BookInfo>,
            com.hazelcast.core.EntryListener<Integer, BookInfo> {
        @Override
        public void entryAdded(EntryEvent<Integer, BookInfo> e) {
            maxVersion.accumulateAndGet(e.getValue().version(), Math::max);
        }

        @Override
        public void entryUpdated(EntryEvent<Integer, BookInfo> e) {
            maxVersion.accumulateAndGet(e.getValue().version(), Math::max);
        }

        @Override
        public void entryRemoved(EntryEvent<Integer, BookInfo> e) {}

        @Override
        public void entryEvicted(EntryEvent<Integer, BookInfo> e) {}

        @Override
        public void entryExpired(EntryEvent<Integer, BookInfo> e) {}

        @Override
        public void mapCleared(com.hazelcast.map.MapEvent e) {}

        @Override
        public void mapEvicted(com.hazelcast.map.MapEvent e) {}
    }

    @Override
    public String design() {
        return WorkerSettings.SHARED;
    }

    @Override
    public void publish(BookUpdate update) {
        // one operation per partition, each with only the terms of that partition
        Map<Integer, Map<String, Integer>> byPartition = new HashMap<>();
        update.tf().forEach((term, tf) -> byPartition
                .computeIfAbsent(partitions.getPartition(term).getPartitionId(), k -> new HashMap<>())
                .put(term, tf));
        List<CompletableFuture<?>> pending = new ArrayList<>();
        for (Map<String, Integer> terms : byPartition.values()) {
            pending.add(postings.submitToKeys(terms.keySet(), new Postings.Add(update.bookId(), terms))
                    .toCompletableFuture());
        }
        CompletableFuture.allOf(pending.toArray(new CompletableFuture[0])).join();
        catalog.put(update.bookId(), update.book());
        cluster.published().set(update.bookId(), update.version());
    }

    @Override
    public void startServing() {
        serving = true;
    }

    @Override
    public void stopServing() {
        serving = false;
    }

    @Override
    public Lookup lookup(List<String> terms) {
        Map<String, Postings> found = postings.getAll(new HashSet<>(terms));
        List<Ranker.TermPostings> list = new ArrayList<>();
        for (String term : terms) {
            Postings p = found.get(term);
            if (p == null) {
                list.add(new Ranker.TermPostings(term, new int[0], new int[0]));
                continue;
            }
            // keep only published books (also gives the right df for the idf)
            int[] ids = new int[p.bookIds().length], tfs = new int[ids.length];
            int n = 0;
            for (int i = 0; i < p.bookIds().length; i++) {
                if (catalog.containsKey(p.bookIds()[i])) {
                    ids[n] = p.bookIds()[i];
                    tfs[n++] = p.tfs()[i];
                }
            }
            list.add(new Ranker.TermPostings(term, java.util.Arrays.copyOf(ids, n), java.util.Arrays.copyOf(tfs, n)));
        }
        return new Lookup(catalog, list, maxVersion.get());
    }

    @Override
    public Map<Integer, BookInfo> books() {
        return catalog;
    }

    @Override
    public Readiness readiness() {
        Map<String, Object> d = new LinkedHashMap<>();
        d.put("books_in_catalog", catalog.size());
        if (!serving) return new Readiness(false, "search role is off", d);
        if (!cluster.running()) return new Readiness(false, "not in the cluster", d);
        int lag = Math.max(0, cluster.published().size() - catalog.size());
        d.put("lag_books", lag);
        if (lag > maxLag) return new Readiness(false, "catalog replica is " + lag + " books behind", d);
        return new Readiness(true, "ok", d);
    }

    @Override
    public Map<String, Object> status() {
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("design", design());
        s.put("serving", serving);
        s.put("books_in_catalog", catalog.size());
        s.put("max_version", maxVersion.get());
        var st = postings.getLocalMapStats();
        s.put("postings_owned_terms", st.getOwnedEntryCount());
        s.put("postings_backup_terms", st.getBackupEntryCount());
        s.put("postings_owned_MB", Math.round(st.getOwnedEntryMemoryCost() / 1e4) / 100.0);
        s.put("postings_backup_MB", Math.round(st.getBackupEntryMemoryCost() / 1e4) / 100.0);
        return s;
    }

    @Override
    public void close() {
        serving = false;
    }
}
