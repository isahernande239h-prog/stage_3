package es.ulpgc.bigdata.searchengine.cluster;

import java.io.Serializable;

/**
 * State of one book in the pipeline, stored in the "tasks" map (key = book id).
 * Every change is a compare-and-set on the whole record, so two workers can never both
 * think they own the same step.
 *
 * QUEUED -> CRAWLING -> CRAWLED -> INDEXING -> INDEXED, or FAILED after too many attempts.
 */
public record Task(int bookId, State state, String owner, long leaseUntil, int attempts,
                   String crawlTask, String crawledBy, long crawledAt,
                   String indexTask, String indexedBy, long indexedAt, long version,
                   String error, long createdAt, long updatedAt) implements Serializable {

    public enum State { QUEUED, CRAWLING, CRAWLED, INDEXING, INDEXED, FAILED }

    public enum Phase { CRAWL, INDEX }

    public static Task queued(int bookId, long now) {
        return new Task(bookId, State.QUEUED, null, 0, 0, null, null, 0, null, null, 0, 0, null, now, now);
    }

    /** The step that is still pending (or running) for this task. */
    public Phase phase() {
        return switch (state) {
            case QUEUED, CRAWLING -> Phase.CRAWL;
            case CRAWLED, INDEXING -> Phase.INDEX;
            default -> null;
        };
    }

    public boolean claimable(Phase p) {
        return (p == Phase.CRAWL && state == State.QUEUED) || (p == Phase.INDEX && state == State.CRAWLED);
    }

    public boolean running() {
        return state == State.CRAWLING || state == State.INDEXING;
    }

    /** Id of the attempt that is running now, e.g. crawl-1342-2. Logged and saved as evidence. */
    public String attemptId() {
        return (phase() == Phase.CRAWL ? "crawl-" : "index-") + bookId + "-" + attempts;
    }

    /**
     * owner is the worker id plus the start of that process (e.g. w3@mf2k9x1c), so the steps of a
     * worker that died are not mistaken for steps of the same worker started again.
     */
    public Task claim(String owner, long leaseUntil, long now) {
        State running = state == State.QUEUED ? State.CRAWLING : State.INDEXING;
        return new Task(bookId, running, owner, leaseUntil, attempts + 1, crawlTask, crawledBy, crawledAt,
                indexTask, indexedBy, indexedAt, version, null, createdAt, now);
    }

    public Task crawled(long now) {
        return new Task(bookId, State.CRAWLED, null, 0, 0, attemptId(), workerOf(owner), now,
                indexTask, indexedBy, indexedAt, version, null, createdAt, now);
    }

    public Task indexed(long version, long now) {
        return new Task(bookId, State.INDEXED, null, 0, 0, crawlTask, crawledBy, crawledAt,
                attemptId(), workerOf(owner), now, version, null, createdAt, now);
    }

    /** Gives the step back so another worker can take it (the attempt is still counted). */
    public Task released(String reason, long now) {
        State back = state == State.CRAWLING ? State.QUEUED : State.CRAWLED;
        return new Task(bookId, back, null, 0, attempts, crawlTask, crawledBy, crawledAt,
                indexTask, indexedBy, indexedAt, version, reason, createdAt, now);
    }

    public Task failed(String reason, long now) {
        return new Task(bookId, State.FAILED, null, 0, attempts, crawlTask, crawledBy, crawledAt,
                indexTask, indexedBy, indexedAt, version, reason, createdAt, now);
    }

    /** The document was lost: the book has to be downloaded again. */
    public Task recrawl(String reason, long now) {
        return new Task(bookId, State.QUEUED, null, 0, 0, crawlTask, crawledBy, crawledAt,
                indexTask, indexedBy, indexedAt, version, reason, createdAt, now);
    }

    /** A document found on a local disk (see LocalDatalake) skips the download. */
    public Task restoredCrawl(String worker, long now) {
        return new Task(bookId, State.CRAWLED, null, 0, 0, "restore-" + bookId, worker, now,
                indexTask, indexedBy, indexedAt, version, null, createdAt, now);
    }

    public static String workerOf(String owner) {
        int at = owner.indexOf('@');
        return at < 0 ? owner : owner.substring(0, at);
    }

    public Task touched(long now) {
        return new Task(bookId, state, owner, leaseUntil, attempts, crawlTask, crawledBy, crawledAt,
                indexTask, indexedBy, indexedAt, version, error, createdAt, now);
    }
}
