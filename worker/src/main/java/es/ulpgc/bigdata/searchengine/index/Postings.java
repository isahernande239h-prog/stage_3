package es.ulpgc.bigdata.searchengine.index;

import com.hazelcast.map.EntryProcessor;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Map;

/** Design B: the postings of one term (book ids sorted, with their tf), stored in the "postings" map. */
public final class Postings implements Serializable {
    private final int[] bookIds;
    private final int[] tfs;

    public Postings(int[] bookIds, int[] tfs) {
        this.bookIds = bookIds;
        this.tfs = tfs;
    }

    public int[] bookIds() {
        return bookIds;
    }

    public int[] tfs() {
        return tfs;
    }

    /** Copy with the book added (or its tf replaced if it was already there). */
    public Postings with(int bookId, int tf) {
        int pos = Arrays.binarySearch(bookIds, bookId);
        if (pos >= 0) {
            int[] t = tfs.clone();
            t[pos] = tf;
            return new Postings(bookIds, t);
        }
        int at = -pos - 1;
        int[] ids = new int[bookIds.length + 1];
        int[] t = new int[tfs.length + 1];
        System.arraycopy(bookIds, 0, ids, 0, at);
        System.arraycopy(tfs, 0, t, 0, at);
        ids[at] = bookId;
        t[at] = tf;
        System.arraycopy(bookIds, at, ids, at + 1, bookIds.length - at);
        System.arraycopy(tfs, at, t, at + 1, tfs.length - at);
        return new Postings(ids, t);
    }

    /**
     * Adds one book to the postings of several terms. It runs on the member that owns each term
     * (and the same processor is applied to the backups), so two indexers writing the same term
     * at the same time can't overwrite each other.
     */
    public record Add(int bookId, Map<String, Integer> tf) implements EntryProcessor<String, Postings, Void> {
        @Override
        public Void process(Map.Entry<String, Postings> entry) {
            Integer f = tf.get(entry.getKey());
            if (f == null) return null;
            Postings current = entry.getValue();
            entry.setValue(current == null ? new Postings(new int[]{bookId}, new int[]{f}) : current.with(bookId, f));
            return null;
        }
    }
}
