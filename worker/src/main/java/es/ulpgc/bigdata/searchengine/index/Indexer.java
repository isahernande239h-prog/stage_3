package es.ulpgc.bigdata.searchengine.index;

import es.ulpgc.bigdata.searchengine.Activity;
import es.ulpgc.bigdata.searchengine.RoleLoop;
import es.ulpgc.bigdata.searchengine.cluster.ClusterNode;
import es.ulpgc.bigdata.searchengine.cluster.Document;
import es.ulpgc.bigdata.searchengine.cluster.Task;
import es.ulpgc.bigdata.searchengine.cluster.TaskBoard;
import es.ulpgc.bigdata.searchengine.text.BookMetadata;
import es.ulpgc.bigdata.searchengine.text.MetadataParser;
import es.ulpgc.bigdata.searchengine.text.Tokenizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Indexing role: takes CRAWLED books from the index queue, reads the document from the shared map
 * (it can be on any member), tokenizes it with the stage 1 rules and publishes the update through
 * the design's backend. The task is marked INDEXED only after publishing.
 */
public class Indexer extends RoleLoop {
    private static final Logger log = LoggerFactory.getLogger(Indexer.class);

    private final ClusterNode cluster;
    private final TaskBoard board;
    private final IndexBackend backend;
    private final Activity activity;
    private final String worker;

    public Indexer(ClusterNode cluster, TaskBoard board, IndexBackend backend, Activity activity,
                   String worker, int threads) {
        super("index", threads);
        this.cluster = cluster;
        this.board = board;
        this.backend = backend;
        this.activity = activity;
        this.worker = worker;
    }

    @Override
    protected void step() throws InterruptedException {
        Integer id = cluster.indexQueue().poll(500, TimeUnit.MILLISECONDS);
        if (id == null) return;
        Optional<Task> claimed = board.claim(id, Task.Phase.INDEX);
        if (claimed.isEmpty()) return;
        Task task = claimed.get();
        long t0 = System.nanoTime();
        try {
            Document doc = cluster.documents().get(id);
            if (doc == null) {
                log.warn("{}: the document is gone from the cluster, it will be downloaded again", task.attemptId());
                board.recrawl(task, "document_missing");
                return;
            }
            BookUpdate update = build(doc, cluster.nextVersion(), worker);
            backend.publish(update);
            if (board.completeIndex(task, update.version())) {
                activity.record(task.attemptId(), "index", id, (System.nanoTime() - t0) / 1e6);
            }
        } catch (RuntimeException e) {
            log.warn("{} failed", task.attemptId(), e);
            board.fail(task, "error: " + e, false);
        }
    }

    static BookUpdate build(Document doc, long version, String worker) {
        Map<String, Integer> tf = Tokenizer.termFrequencies(doc.body());
        int tokens = tf.values().stream().mapToInt(Integer::intValue).sum();
        BookMetadata m = MetadataParser.parse(doc.header());
        BookInfo info = new BookInfo(doc.bookId(), m.title(), m.author(), m.language(), m.year(), m.releaseYear(),
                tf.size(), tokens, version, worker, Instant.now().toString());
        return new BookUpdate(info, new HashMap<>(tf));
    }
}
