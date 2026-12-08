package es.ulpgc.bigdata.searchengine.index;

import es.ulpgc.bigdata.searchengine.search.Ranker;

import java.util.List;
import java.util.Map;

/**
 * Where the inverted index lives. This is the decision that changes between the two designs:
 * - {@link ReplicatedIndex} (design A): every search worker keeps a full copy on its own disk.
 * - {@link SharedIndex} (design B): one index partitioned over the memory of all the members.
 */
public interface IndexBackend {

    /** Books visible to search on this worker, and the postings of the terms restricted to them. */
    record Lookup(Map<Integer, BookInfo> books, List<Ranker.TermPostings> postings, long version) {}

    record Readiness(boolean ready, String reason, Map<String, Object> details) {}

    String design();

    /** Called by the indexers. When it returns, the update has been published. */
    void publish(BookUpdate update);

    /** The search role was switched on/off on this worker. */
    void startServing();

    void stopServing();

    Lookup lookup(List<String> terms) throws Exception;

    Map<Integer, BookInfo> books() throws Exception;

    /** Whether this worker can answer searches with the published index state. */
    Readiness readiness();

    Map<String, Object> status();

    void close();
}
