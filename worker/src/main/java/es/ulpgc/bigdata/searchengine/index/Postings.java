package es.ulpgc.bigdata.searchengine.index;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * Design B: the postings of one term (book ids sorted, with their tf), stored in the "postings" map.
 * DataSerializable instead of java.io.Serializable: every update deserializes and serializes the
 * value again, and Java serialization made indexing about three times slower.
 */
public final class Postings implements DataSerializable {
    private int[] bookIds;
    private int[] tfs;

    public Postings() {   // for Hazelcast
    }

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

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeIntArray(bookIds);
        out.writeIntArray(tfs);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        bookIds = in.readIntArray();
        tfs = in.readIntArray();
    }

    /**
     * Adds one book to the postings of several terms. It runs on the member that owns each term
     * (and the same processor is applied to the backups), so two indexers writing the same term
     * at the same time can't overwrite each other.
     */
    public static final class Add implements EntryProcessor<String, Postings, Void>, DataSerializable {
        private int bookId;
        private Map<String, Integer> tf;

        public Add() {   // for Hazelcast
        }

        public Add(int bookId, Map<String, Integer> tf) {
            this.bookId = bookId;
            this.tf = tf;
        }

        @Override
        public Void process(Map.Entry<String, Postings> entry) {
            Integer f = tf.get(entry.getKey());
            if (f == null) return null;
            Postings current = entry.getValue();
            entry.setValue(current == null ? new Postings(new int[]{bookId}, new int[]{f}) : current.with(bookId, f));
            return null;
        }

        @Override
        public void writeData(ObjectDataOutput out) throws IOException {
            out.writeInt(bookId);
            out.writeInt(tf.size());
            for (Map.Entry<String, Integer> e : tf.entrySet()) {
                out.writeString(e.getKey());
                out.writeInt(e.getValue());
            }
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
            bookId = in.readInt();
            int n = in.readInt();
            tf = new HashMap<>(n * 2);
            for (int i = 0; i < n; i++) tf.put(in.readString(), in.readInt());
        }
    }
}
