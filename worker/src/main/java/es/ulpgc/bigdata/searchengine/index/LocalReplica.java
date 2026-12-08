package es.ulpgc.bigdata.searchengine.index;

import es.ulpgc.bigdata.searchengine.search.Ranker;
import org.sqlite.SQLiteConfig;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Design A: the complete index of one search worker, in a SQLite file on its own disk (the same
 * tables as the stage 2 datamart). Only the sync thread writes; searches read in a read
 * transaction, so they always see whole books.
 */
public class LocalReplica implements AutoCloseable {
    private final Path file;
    private final Connection writer;
    private final ThreadLocal<Connection> readers = new ThreadLocal<>();
    private final List<Connection> openReaders = new ArrayList<>();
    private final Map<Integer, Long> applied = new ConcurrentHashMap<>();
    private volatile long maxVersion;
    private volatile Snapshot cache = new Snapshot(-1, Map.of());

    /** Metadata of all the local books for one value of the local change counter. */
    record Snapshot(long changes, Map<Integer, BookInfo> books) {}

    public LocalReplica(Path dataDir) {
        this.file = dataDir.resolve("replica").resolve("index.db");
        try {
            Files.createDirectories(file.getParent());
            SQLiteConfig cfg = new SQLiteConfig();
            cfg.setJournalMode(SQLiteConfig.JournalMode.WAL);
            cfg.setSynchronous(SQLiteConfig.SynchronousMode.NORMAL);
            cfg.setBusyTimeout(30_000);
            cfg.setCacheSize(-65_536);   // 64 MB of pages instead of the default 2 MB
            writer = cfg.createConnection("jdbc:sqlite:" + file);
            try (Statement st = writer.createStatement()) {
                st.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS books (
                            book_id INTEGER PRIMARY KEY, title TEXT, author TEXT, language TEXT, year INTEGER,
                            release_year INTEGER, terms INTEGER, tokens INTEGER, version INTEGER,
                            indexed_by TEXT, indexed_at TEXT)""");
                st.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS postings (
                            term TEXT NOT NULL, book_id INTEGER NOT NULL, tf INTEGER NOT NULL,
                            PRIMARY KEY (term, book_id)) WITHOUT ROWID""");
                st.executeUpdate("CREATE INDEX IF NOT EXISTS postings_by_book ON postings(book_id)");
                st.executeUpdate("CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value INTEGER)");
                st.executeUpdate("INSERT OR IGNORE INTO state VALUES ('changes', 0)");
                try (ResultSet rs = st.executeQuery("SELECT book_id, version FROM books")) {
                    while (rs.next()) applied.put(rs.getInt(1), rs.getLong(2));
                }
            }
            maxVersion = applied.values().stream().mapToLong(Long::longValue).max().orElse(0);
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("cannot open the local index " + file, e);
        }
    }

    /** Applies a batch of updates in one transaction. Updates older than what we have are skipped. */
    public synchronized int apply(List<BookUpdate> batch) throws SQLException {
        List<BookUpdate> todo = batch.stream()
                .filter(u -> applied.getOrDefault(u.bookId(), -1L) < u.version()).toList();
        if (todo.isEmpty()) return 0;
        exec("BEGIN IMMEDIATE");
        try (PreparedStatement del = writer.prepareStatement("DELETE FROM postings WHERE book_id = ?");
             PreparedStatement ins = writer.prepareStatement("INSERT INTO postings VALUES (?, ?, ?)");
             PreparedStatement book = writer.prepareStatement(
                     "INSERT OR REPLACE INTO books VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")) {
            for (BookUpdate u : todo) {
                del.setInt(1, u.bookId());
                del.executeUpdate();
                // in term order: the rows go to neighbouring pages of the (term, book_id) tree
                for (Map.Entry<String, Integer> e : new TreeMap<>(u.tf()).entrySet()) {
                    ins.setString(1, e.getKey());
                    ins.setInt(2, u.bookId());
                    ins.setInt(3, e.getValue());
                    ins.addBatch();
                }
                ins.executeBatch();
                BookInfo b = u.book();
                book.setInt(1, b.bookId());
                book.setString(2, b.title());
                book.setString(3, b.author());
                book.setString(4, b.language());
                setInt(book, 5, b.year());
                setInt(book, 6, b.releaseYear());
                book.setInt(7, b.terms());
                book.setInt(8, b.tokens());
                book.setLong(9, b.version());
                book.setString(10, b.indexedBy());
                book.setString(11, b.indexedAt());
                book.executeUpdate();
            }
            exec("UPDATE state SET value = value + 1 WHERE key = 'changes'");
            exec("COMMIT");
        } catch (SQLException | RuntimeException e) {
            try {
                exec("ROLLBACK");
            } catch (SQLException ignored) {
                // SQLite may have rolled back already
            }
            throw e;
        }
        for (BookUpdate u : todo) {
            applied.put(u.bookId(), u.version());
            maxVersion = Math.max(maxVersion, u.version());
        }
        return todo.size();
    }

    /** book id -> version of what this replica has. */
    public Map<Integer, Long> applied() {
        return applied;
    }

    public int count() {
        return applied.size();
    }

    public long maxVersion() {
        return maxVersion;
    }

    public IndexBackend.Lookup lookup(List<String> terms) throws SQLException {
        return read(c -> {
            Snapshot snap = snapshot(c);
            List<Ranker.TermPostings> postings = new ArrayList<>();
            for (String term : terms) postings.add(postings(c, term));
            return new IndexBackend.Lookup(snap.books(), postings, maxVersion);
        });
    }

    public Map<Integer, BookInfo> books() throws SQLException {
        return read(c -> snapshot(c).books());
    }

    private interface ReadTx<T> {
        T run(Connection c) throws SQLException;
    }

    private <T> T read(ReadTx<T> tx) throws SQLException {
        Connection c = readers.get();
        if (c == null || c.isClosed()) {
            SQLiteConfig cfg = new SQLiteConfig();
            cfg.setReadOnly(true);
            cfg.setBusyTimeout(5_000);
            c = cfg.createConnection("jdbc:sqlite:" + file);
            readers.set(c);
            synchronized (openReaders) {
                openReaders.add(c);
            }
        }
        c.setAutoCommit(false);
        try {
            return tx.run(c);
        } finally {
            c.commit();
            c.setAutoCommit(true);
        }
    }

    private Snapshot snapshot(Connection c) throws SQLException {
        long changes;
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT value FROM state WHERE key = 'changes'")) {
            changes = rs.getLong(1);
        }
        Snapshot current = cache;
        if (current.changes() == changes) return current;
        Map<Integer, BookInfo> books = new HashMap<>();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(
                "SELECT book_id, title, author, language, year, release_year, terms, tokens, version, "
                        + "indexed_by, indexed_at FROM books")) {
            while (rs.next()) {
                books.put(rs.getInt(1), new BookInfo(rs.getInt(1), rs.getString(2), rs.getString(3),
                        rs.getString(4), (Integer) rs.getObject(5), (Integer) rs.getObject(6), rs.getInt(7),
                        rs.getInt(8), rs.getLong(9), rs.getString(10), rs.getString(11)));
            }
        }
        Snapshot fresh = new Snapshot(changes, Map.copyOf(books));
        if (fresh.changes() > cache.changes()) cache = fresh;
        return fresh;
    }

    private static Ranker.TermPostings postings(Connection c, String term) throws SQLException {
        int[] ids = new int[16], tfs = new int[16];
        int n = 0;
        try (PreparedStatement st = c.prepareStatement(
                "SELECT book_id, tf FROM postings WHERE term = ? ORDER BY book_id")) {
            st.setString(1, term);
            try (ResultSet rs = st.executeQuery()) {
                while (rs.next()) {
                    if (n == ids.length) {
                        ids = Arrays.copyOf(ids, n * 2);
                        tfs = Arrays.copyOf(tfs, n * 2);
                    }
                    ids[n] = rs.getInt(1);
                    tfs[n++] = rs.getInt(2);
                }
            }
        }
        return new Ranker.TermPostings(term, Arrays.copyOf(ids, n), Arrays.copyOf(tfs, n));
    }

    /** Size on disk (file + WAL not checkpointed yet). */
    public long sizeBytes() {
        long size = 0;
        for (String suffix : new String[]{"", "-wal"}) {
            Path p = file.resolveSibling(file.getFileName() + suffix);
            try {
                if (Files.exists(p)) size += Files.size(p);
            } catch (IOException ignored) {
                // can disappear during a checkpoint
            }
        }
        return size;
    }

    private void exec(String sql) throws SQLException {
        try (Statement st = writer.createStatement()) {
            st.execute(sql);
        }
    }

    private static void setInt(PreparedStatement st, int i, Integer value) throws SQLException {
        if (value == null) st.setNull(i, Types.INTEGER);
        else st.setInt(i, value);
    }

    @Override
    public void close() {
        try {
            writer.close();
            synchronized (openReaders) {
                for (Connection c : openReaders) c.close();
            }
        } catch (SQLException ignored) {
            // closing anyway
        }
    }
}
