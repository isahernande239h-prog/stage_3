package es.ulpgc.bigdata.searchengine.cluster;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * A downloaded book, already split into header and body. Stored in the "documents" map, so an
 * indexer on any node can read it. rawSha256 is the checksum of the file as it was downloaded and
 * contentSha256 the one of what is stored (used by the integrity checks).
 */
public record Document(int bookId, String header, String body, String rawSha256, String contentSha256,
                       int rawBytes, String crawledBy, long crawledAt) implements Serializable {

    public static Document of(int bookId, String header, String body, byte[] raw, String worker, long now) {
        return new Document(bookId, header, body, sha256(raw), contentSha256(header, body), raw.length, worker, now);
    }

    public static String contentSha256(String header, String body) {
        return sha256((header + "\n\n" + body).getBytes(StandardCharsets.UTF_8));
    }

    /** True if the stored text still matches the checksum taken when it was downloaded. */
    public boolean intact() {
        return contentSha256.equals(contentSha256(header, body));
    }

    public static String sha256(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
