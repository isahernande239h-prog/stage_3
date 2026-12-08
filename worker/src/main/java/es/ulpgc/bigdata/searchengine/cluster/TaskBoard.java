package es.ulpgc.bigdata.searchengine.cluster;

import com.hazelcast.collection.IQueue;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.IMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * How workers find, claim and finish work.
 *
 * - The queues only say "this book may have work". The truth is the "tasks" map.
 * - Claiming is a compare-and-set (IMap.replace(key, old, new)), so only one worker wins, and the
 *   winner gets a lease. Finishing is another compare-and-set from the claimed record.
 * - Every member runs reap() over the entries it owns. A step whose owner has left the cluster, or
 *   whose lease has expired, goes back to the queue. When a member dies its backups are promoted,
 *   so the new owner of those entries does the reaping.
 */
public class TaskBoard {
    private static final Logger log = LoggerFactory.getLogger(TaskBoard.class);
    /** A queued step that hasn't moved for this long, with an empty queue, is offered again. */
    static final long REQUEUE_AFTER_MS = 5_000;

    private final ClusterNode cluster;
    private final String worker;
    private final long leaseMs;
    private final int maxAttempts;

    public TaskBoard(ClusterNode cluster, String worker, long leaseMs, int maxAttempts) {
        this.cluster = cluster;
        this.worker = worker;
        this.leaseMs = leaseMs;
        this.maxAttempts = maxAttempts;
    }

    /** Adds books to crawl. A book that is already known is ignored, so nothing is downloaded twice. */
    public Map<String, Object> submit(Collection<Integer> bookIds) {
        long now = System.currentTimeMillis();
        // one call for all the books: Hazelcast groups the keys by partition and runs the
        // processor where each entry lives, so a book that already has a task is left alone
        Map<Integer, Boolean> result = cluster.tasks().executeOnKeys(new LinkedHashSet<>(bookIds), new AddIfAbsent(now));
        List<Integer> added = new ArrayList<>();
        result.forEach((id, isNew) -> {
            if (isNew) added.add(id);
        });
        Collections.sort(added);
        if (!added.isEmpty()) cluster.crawlQueue().addAll(added);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("added", added.size());
        body.put("already_known", bookIds.size() - added.size());
        return body;
    }

    record AddIfAbsent(long now) implements EntryProcessor<Integer, Task, Boolean> {
        @Override
        public Boolean process(Map.Entry<Integer, Task> entry) {
            if (entry.getValue() != null) return false;
            entry.setValue(Task.queued(entry.getKey(), now));
            return true;
        }
    }

    /** Takes the next step of the book if nobody else has it. */
    public Optional<Task> claim(int bookId, Task.Phase phase) {
        IMap<Integer, Task> tasks = cluster.tasks();
        Task current = tasks.get(bookId);
        if (current == null || !current.claimable(phase)) return Optional.empty();
        long now = System.currentTimeMillis();
        Task mine = current.claim(cluster.incarnation(), now + leaseMs, now);
        return tasks.replace(bookId, current, mine) ? Optional.of(mine) : Optional.empty();
    }

    /** Marks the crawl as done and hands the book to the indexers. False if we lost the lease meanwhile. */
    public boolean completeCrawl(Task claimed) {
        boolean ok = cluster.tasks().replace(claimed.bookId(), claimed, claimed.crawled(System.currentTimeMillis()));
        if (ok) cluster.indexQueue().offer(claimed.bookId());
        else log.warn("{}: lease lost before finishing, someone else will redo it", claimed.attemptId());
        return ok;
    }

    public boolean completeIndex(Task claimed, long version) {
        boolean ok = cluster.tasks().replace(claimed.bookId(), claimed, claimed.indexed(version, System.currentTimeMillis()));
        if (!ok) log.warn("{}: lease lost before finishing, someone else will redo it", claimed.attemptId());
        return ok;
    }

    /** A step that went wrong: back to the queue, or FAILED if it is permanent or out of attempts. */
    public void fail(Task claimed, String reason, boolean permanent) {
        long now = System.currentTimeMillis();
        boolean giveUp = permanent || claimed.attempts() >= maxAttempts;
        Task next = giveUp ? claimed.failed(reason, now) : claimed.released(reason, now);
        if (cluster.tasks().replace(claimed.bookId(), claimed, next) && !giveUp) offer(next);
        log.info("{} failed ({}){}", claimed.attemptId(), reason, giveUp ? ", giving up" : ", will retry");
    }

    /** The indexer couldn't find the document (it was lost): download it again. */
    public void recrawl(Task claimed, String reason) {
        Task next = claimed.recrawl(reason, System.currentTimeMillis());
        if (cluster.tasks().replace(claimed.bookId(), claimed, next)) offer(next);
    }

    /** Puts a document found on a local disk back into the flow without downloading it again. */
    public void restored(int bookId) {
        IMap<Integer, Task> tasks = cluster.tasks();
        long now = System.currentTimeMillis();
        Task current = tasks.get(bookId);
        if (current == null) {
            Task t = Task.queued(bookId, now).restoredCrawl(worker, now);
            if (tasks.putIfAbsent(bookId, t) == null) cluster.indexQueue().offer(bookId);
        } else if (current.state() == Task.State.QUEUED) {
            Task t = current.restoredCrawl(worker, now);
            if (tasks.replace(bookId, current, t)) cluster.indexQueue().offer(bookId);
        }
    }

    private void offer(Task t) {
        if (t.phase() == Task.Phase.CRAWL) cluster.crawlQueue().offer(t.bookId());
        else if (t.phase() == Task.Phase.INDEX) cluster.indexQueue().offer(t.bookId());
    }

    /**
     * Recovery, run periodically by every member on the entries it owns. Returns how many steps
     * were given back to the queues.
     */
    public int reap() {
        IMap<Integer, Task> tasks = cluster.tasks();
        Set<String> alive = cluster.aliveOwners();
        long now = System.currentTimeMillis();
        boolean crawlIdle = cluster.crawlQueue().isEmpty();
        boolean indexIdle = cluster.indexQueue().isEmpty();
        int recovered = 0;
        for (int id : tasks.localKeySet()) {
            Task t = tasks.get(id);
            if (t == null) continue;
            if (t.running() && (!alive.contains(t.owner()) || now > t.leaseUntil())) {
                String why = alive.contains(t.owner()) ? "lease_expired" : "owner_left:" + t.owner();
                Task back = t.released(why, now);
                if (tasks.replace(id, t, back)) {
                    offer(back);
                    recovered++;
                    log.info("{} taken back from {} ({})", t.attemptId(), t.owner(), why);
                }
            } else if (!t.running() && t.phase() != null && now - t.updatedAt() > REQUEUE_AFTER_MS
                    && (t.phase() == Task.Phase.CRAWL ? crawlIdle : indexIdle)) {
                // its queue is empty but the step is still pending: the queue entry was lost
                // (taken by a worker that died before claiming it, or a lost queue partition)
                Task touched = t.touched(now);
                if (tasks.replace(id, t, touched)) {
                    offer(touched);
                    recovered++;
                }
            }
        }
        return recovered;
    }

    public Map<String, Object> counts() {
        Map<Task.State, Integer> byState = new EnumMap<>(Task.State.class);
        for (Task.State s : Task.State.values()) byState.put(s, 0);
        for (Task t : cluster.tasks().values()) byState.merge(t.state(), 1, Integer::sum);
        Map<String, Object> body = new LinkedHashMap<>();
        int total = 0;
        for (Map.Entry<Task.State, Integer> e : byState.entrySet()) {
            body.put(e.getKey().name().toLowerCase(), e.getValue());
            total += e.getValue();
        }
        body.put("total", total);
        body.put("crawl_queue", cluster.crawlQueue().size());
        body.put("index_queue", cluster.indexQueue().size());
        return body;
    }
}
