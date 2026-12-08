package es.ulpgc.bigdata.searchengine.index;

import java.io.Serializable;
import java.util.HashMap;

/**
 * Result of indexing one book: its metadata and term frequencies, with the cluster-wide version
 * of the update. Both designs publish the same thing; they only differ in where it ends up.
 */
public record BookUpdate(BookInfo book, HashMap<String, Integer> tf) implements Serializable {

    public int bookId() {
        return book.bookId();
    }

    public long version() {
        return book.version();
    }
}
