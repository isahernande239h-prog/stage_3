package es.ulpgc.bigdata.searchengine.crawl;

import es.ulpgc.bigdata.searchengine.cluster.Document;
import es.ulpgc.bigdata.searchengine.web.Server;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Copy on the crawler's own disk of the documents it downloads (range layout from stage 1:
 * datalake/001000/1342.header.txt). The shared copy is the "documents" map; this one survives
 * a restart of the whole cluster, and a worker that comes back puts its documents into the map again.
 */
public class LocalDatalake {
    private final Path root;

    public LocalDatalake(Path dataDir) {
        this.root = dataDir.resolve("datalake");
    }

    static String bucket(int bookId) {
        return String.format("%06d", bookId / 1000 * 1000);
    }

    private Path base(int bookId) {
        return root.resolve(bucket(bookId)).resolve(String.valueOf(bookId));
    }

    /** Header, body and a small json with the checksums. Each file is written to .tmp and renamed. */
    public void write(Document d) throws IOException {
        Path base = base(d.bookId());
        Files.createDirectories(base.getParent());
        Document meta = new Document(d.bookId(), null, null, d.rawSha256(), d.contentSha256(), d.rawBytes(),
                d.crawledBy(), d.crawledAt());
        writeAtomic(sibling(base, ".header.txt"), d.header());
        writeAtomic(sibling(base, ".body.txt"), d.body());
        writeAtomic(sibling(base, ".json"), Server.GSON.toJson(meta));   // last: marks the book as complete
    }

    public Document read(int bookId) throws IOException {
        Path base = base(bookId);
        Document meta = Server.GSON.fromJson(Files.readString(sibling(base, ".json")), Document.class);
        return new Document(bookId, Files.readString(sibling(base, ".header.txt")),
                Files.readString(sibling(base, ".body.txt")), meta.rawSha256(), meta.contentSha256(),
                meta.rawBytes(), meta.crawledBy(), meta.crawledAt());
    }

    /** Ids of the complete books on this disk. */
    public List<Integer> books() throws IOException {
        List<Integer> ids = new ArrayList<>();
        if (!Files.isDirectory(root)) return ids;
        try (Stream<Path> files = Files.walk(root, 2)) {
            files.map(p -> p.getFileName().toString())
                    .filter(n -> n.matches("[0-9]+\\.json"))
                    .forEach(n -> ids.add(Integer.parseInt(n.substring(0, n.length() - 5))));
        }
        return ids;
    }

    private static Path sibling(Path base, String suffix) {
        return base.resolveSibling(base.getFileName() + suffix);
    }

    private static void writeAtomic(Path target, String text) throws IOException {
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        Files.writeString(tmp, text, StandardCharsets.UTF_8);
        Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
}
