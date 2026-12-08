package es.ulpgc.bigdata.searchengine.search;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.function.IntPredicate;

/**
 * AND intersection and TF-IDF scoring: score(b) = sum of tf(t,b) * ln(1 + N / df(t)).
 * It doesn't depend on the database, so it can be tested and measured on its own (JMH).
 */
public final class Ranker {

    /** Postings of a term, with the ids sorted in ascending order. */
    public record TermPostings(String term, int[] bookIds, int[] tfs) {
        public int df() {
            return bookIds.length;
        }
    }

    public record Hit(int bookId, double score) {}

    /** Total order: score descending and, on ties, book_id ascending. This way pages are stable. */
    public static final Comparator<Hit> ORDER = Comparator.comparingDouble(Hit::score).reversed()
            .thenComparingInt(Hit::bookId);

    private Ranker() {}

    public static List<Hit> rank(List<TermPostings> terms, int totalBooks, IntPredicate filter) {
        if (terms.isEmpty()) return List.of();
        // walk through the rarest term and look up each id in the others
        TermPostings[] sorted = terms.toArray(new TermPostings[0]);
        Arrays.sort(sorted, Comparator.comparingInt(TermPostings::df));
        if (sorted[0].df() == 0) return List.of();

        double[] idf = new double[sorted.length];
        for (int i = 0; i < sorted.length; i++) idf[i] = Math.log(1.0 + (double) totalBooks / sorted[i].df());

        List<Hit> hits = new ArrayList<>();
        TermPostings rarest = sorted[0];
        candidates:
        for (int k = 0; k < rarest.bookIds().length; k++) {
            int bookId = rarest.bookIds()[k];
            double score = rarest.tfs()[k] * idf[0];
            for (int i = 1; i < sorted.length; i++) {
                int pos = Arrays.binarySearch(sorted[i].bookIds(), bookId);
                if (pos < 0) continue candidates;
                score += sorted[i].tfs()[pos] * idf[i];
            }
            if (filter.test(bookId)) hits.add(new Hit(bookId, score));
        }
        hits.sort(ORDER);
        return hits;
    }
}
