package es.ulpgc.bigdata.searchengine.index;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * Result of indexing one book: its metadata and term frequencies, with the cluster-wide version
 * of the update. Both designs publish the same thing; they only differ in where it ends up.
 * The tf map is written by hand (DataSerializable): with Java serialization a book of a few
 * thousand terms was slow to store and to read back.
 */
public final class BookUpdate implements DataSerializable {
    private BookInfo book;
    private HashMap<String, Integer> tf;

    public BookUpdate() {   // for Hazelcast
    }

    public BookUpdate(BookInfo book, HashMap<String, Integer> tf) {
        this.book = book;
        this.tf = tf;
    }

    public BookInfo book() {
        return book;
    }

    public HashMap<String, Integer> tf() {
        return tf;
    }

    public int bookId() {
        return book.bookId();
    }

    public long version() {
        return book.version();
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(book);
        out.writeInt(tf.size());
        for (Map.Entry<String, Integer> e : tf.entrySet()) {
            out.writeString(e.getKey());
            out.writeInt(e.getValue());
        }
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        book = in.readObject();
        int n = in.readInt();
        tf = new HashMap<>(n * 2);
        for (int i = 0; i < n; i++) tf.put(in.readString(), in.readInt());
    }
}
