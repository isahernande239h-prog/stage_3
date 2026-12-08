package es.ulpgc.bigdata.searchengine.crawl;

import es.ulpgc.bigdata.searchengine.Activity;
import es.ulpgc.bigdata.searchengine.RoleLoop;
import es.ulpgc.bigdata.searchengine.cluster.ClusterNode;
import es.ulpgc.bigdata.searchengine.cluster.Document;
import es.ulpgc.bigdata.searchengine.cluster.Task;
import es.ulpgc.bigdata.searchengine.cluster.TaskBoard;
import es.ulpgc.bigdata.searchengine.text.BookSplitter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Crawling role: takes book ids from the crawl queue, downloads them and stores the document in
 * the shared "documents" map (and on the local disk). Only then is the book marked CRAWLED and
 * offered to the indexers, so an indexer never gets a book that isn't ready.
 */
public class Crawler extends RoleLoop {
    private static final Logger log = LoggerFactory.getLogger(Crawler.class);

    private final ClusterNode cluster;
    private final TaskBoard board;
    private final GutenbergClient client;
    private final LocalDatalake localCopy;   // null if KEEP_LOCAL_COPY=false
    private final Activity activity;
    private final String worker;

    public Crawler(ClusterNode cluster, TaskBoard board, GutenbergClient client, LocalDatalake localCopy,
                   Activity activity, String worker, int threads) {
        super("crawl", threads);
        this.cluster = cluster;
        this.board = board;
        this.client = client;
        this.localCopy = localCopy;
        this.activity = activity;
        this.worker = worker;
    }

    @Override
    protected void step() throws InterruptedException {
        Integer id = cluster.crawlQueue().poll(500, TimeUnit.MILLISECONDS);
        if (id == null) return;
        Optional<Task> claimed = board.claim(id, Task.Phase.CRAWL);
        if (claimed.isEmpty()) return;   // already taken or done
        Task task = claimed.get();
        long t0 = System.nanoTime();
        try {
            byte[] raw = client.fetch(id);
            BookSplitter.Parts parts = BookSplitter.split(BookSplitter.decode(raw));
            Document doc = Document.of(id, parts.header(), parts.body(), raw, worker, System.currentTimeMillis());
            cluster.documents().set(id, doc);   // returns once the backups have it too
            if (localCopy != null) localCopy.write(doc);
            if (board.completeCrawl(task)) {
                activity.record(task.attemptId(), "crawl", id, (System.nanoTime() - t0) / 1e6);
            }
        } catch (GutenbergClient.NotFoundException e) {
            board.fail(task, "not_found", true);
        } catch (BookSplitter.NoMarkersException e) {
            board.fail(task, "unsupported_format", true);
        } catch (IOException e) {
            board.fail(task, "download_error: " + e.getMessage(), false);
        } catch (RuntimeException e) {
            // e.g. the cluster lost the partition while we were writing
            log.warn("{} failed", task.attemptId(), e);
            board.fail(task, "error: " + e, false);
        }
    }

    /** At start-up: puts the documents of the local disk back into the cluster if they are missing. */
    public int restoreLocalCopy() throws IOException {
        if (localCopy == null) return 0;
        int restored = 0;
        for (int id : localCopy.books()) {
            if (cluster.documents().containsKey(id)) continue;
            Document doc = localCopy.read(id);
            if (!doc.intact()) {
                log.warn("local copy of book {} is damaged, skipped", id);
                continue;
            }
            if (cluster.documents().putIfAbsent(id, doc) == null) {
                board.restored(id);
                restored++;
            }
        }
        if (restored > 0) log.info("{} documents restored from the local disk", restored);
        return restored;
    }
}
