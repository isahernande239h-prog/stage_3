package es.ulpgc.bigdata.searchengine.cluster;

import es.ulpgc.bigdata.searchengine.index.Postings;
import org.junit.jupiter.api.Test;

import java.util.AbstractMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class TaskTest {

    @Test
    void goesThroughTheWholePipeline() {
        Task t = Task.queued(1342, 0);
        assertTrue(t.claimable(Task.Phase.CRAWL));
        assertFalse(t.claimable(Task.Phase.INDEX));

        Task crawling = t.claim("w1@k3x9", 100, 1);
        assertEquals(Task.State.CRAWLING, crawling.state());
        assertEquals("w1@k3x9", crawling.owner());
        assertEquals("crawl-1342-1", crawling.attemptId());
        assertFalse(crawling.claimable(Task.Phase.CRAWL));   // nobody else can take it

        Task crawled = crawling.crawled(2);
        assertEquals("w1", crawled.crawledBy());
        assertEquals("crawl-1342-1", crawled.crawlTask());
        assertTrue(crawled.claimable(Task.Phase.INDEX));

        Task indexing = crawled.claim("w2", 100, 3);
        Task indexed = indexing.indexed(7, 4);
        assertEquals(Task.State.INDEXED, indexed.state());
        assertEquals("w2", indexed.indexedBy());
        assertEquals("index-1342-1", indexed.indexTask());
        assertEquals(7, indexed.version());
        assertNull(indexed.phase());
    }

    @Test
    void releasedStepsGoBackToTheirQueueAndKeepTheAttempt() {
        Task crawling = Task.queued(5, 0).claim("w1", 100, 1);
        Task back = crawling.released("owner_left:w1", 2);
        assertEquals(Task.State.QUEUED, back.state());
        assertNull(back.owner());
        assertEquals(1, back.attempts());
        assertEquals("crawl-5-2", back.claim("w2", 100, 3).attemptId());

        Task indexing = crawling.crawled(2).claim("w3", 100, 3);
        assertEquals(Task.State.CRAWLED, indexing.released("lease_expired", 4).state());
    }

    @Test
    void equalRecordsAreEqualForCompareAndSet() {
        // IMap.replace(key, old, new) compares the serialized values: same fields, same bytes
        Task a = Task.queued(9, 10).claim("w1", 100, 11);
        Task b = Task.queued(9, 10).claim("w1", 100, 11);
        assertEquals(a, b);
    }

    @Test
    void postingsStaySortedAndReplaceTheTf() {
        Postings p = new Postings(new int[]{3, 10}, new int[]{1, 1});
        Postings q = p.with(5, 4).with(1, 2).with(10, 9);
        assertArrayEquals(new int[]{1, 3, 5, 10}, q.bookIds());
        assertArrayEquals(new int[]{2, 1, 4, 9}, q.tfs());
        assertArrayEquals(new int[]{3, 10}, p.bookIds());   // the original is not modified
    }

    @Test
    void addProcessorOnlyTouchesItsTerms() {
        Postings.Add add = new Postings.Add(7, Map.of("sea", 3));
        Map.Entry<String, Postings> sea = new AbstractMap.SimpleEntry<>("sea", null);
        add.process(sea);
        assertArrayEquals(new int[]{7}, sea.getValue().bookIds());
        assertArrayEquals(new int[]{3}, sea.getValue().tfs());

        Map.Entry<String, Postings> ship = new AbstractMap.SimpleEntry<>("ship", null);
        add.process(ship);
        assertNull(ship.getValue());
    }

    @Test
    void documentChecksumDetectsChanges() {
        Document d = Document.of(1, "Title: A", "body text", "raw".getBytes(), "w1", 0);
        assertTrue(d.intact());
        Document changed = new Document(1, "Title: A", "body text!", d.rawSha256(), d.contentSha256(), 3, "w1", 0);
        assertFalse(changed.intact());
    }
}
