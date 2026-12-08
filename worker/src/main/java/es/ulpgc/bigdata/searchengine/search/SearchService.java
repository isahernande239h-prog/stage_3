package es.ulpgc.bigdata.searchengine.search;

import es.ulpgc.bigdata.searchengine.index.BookInfo;
import es.ulpgc.bigdata.searchengine.index.IndexBackend;
import es.ulpgc.bigdata.searchengine.text.Tokenizer;
import es.ulpgc.bigdata.searchengine.web.ApiError;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.IntPredicate;

/**
 * Search role. The same code for both designs: the backend gives the visible books and the
 * postings, and the ranking (AND + TF-IDF from stage 2) is computed here, on the worker that got
 * the request. Responses have the same format as in stage 2.
 */
public class SearchService {
    private final IndexBackend index;

    public SearchService(IndexBackend index) {
        this.index = index;
    }

    public Map<String, Object> search(SearchParams p) throws Exception {
        List<String> terms = new ArrayList<>(new LinkedHashSet<>(Tokenizer.tokenize(p.q())));
        IndexBackend.Lookup found = index.lookup(terms);
        Map<Integer, BookInfo> books = found.books();
        List<Ranker.Hit> hits = Ranker.rank(found.postings(), books.size(), filter(p, books));

        List<Map<String, Object>> page = new ArrayList<>();
        for (int i = p.offset(); i < Math.min(hits.size(), p.offset() + p.limit()); i++) {
            Ranker.Hit hit = hits.get(i);
            BookInfo b = books.get(hit.bookId());
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("book_id", b.bookId());
            row.put("title", b.title());
            row.put("author", b.author());
            row.put("language", b.language());
            row.put("year", b.year());
            row.put("score", Math.round(hit.score() * 10_000) / 10_000.0);
            page.add(row);
        }

        Map<String, Object> filters = new LinkedHashMap<>();
        if (p.author() != null) filters.put("author", p.author());
        if (p.language() != null) filters.put("language", p.language());
        if (p.year() != null) filters.put("year", p.year());

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("query", p.q());
        body.put("terms", terms);
        body.put("filters", filters);
        body.put("total", hits.size());
        body.put("offset", p.offset());
        body.put("limit", p.limit());
        body.put("count", page.size());
        body.put("books_visible", books.size());
        body.put("index_version", found.version());
        body.put("results", page);
        return body;
    }

    /** Filters combined with AND. A book without that field (e.g. no year) doesn't match the filter. */
    private static IntPredicate filter(SearchParams p, Map<Integer, BookInfo> books) {
        String author = p.author() == null ? null : p.author().toLowerCase(Locale.ROOT);
        return id -> {
            BookInfo b = books.get(id);
            if (b == null) return false;
            if (author != null && (b.author() == null || !b.author().toLowerCase(Locale.ROOT).contains(author))) {
                return false;
            }
            if (p.language() != null && !p.language().equals(b.language())) return false;
            return p.year() == null || p.year().equals(b.year());
        };
    }

    public Map<String, Object> filters() throws Exception {
        Map<Integer, BookInfo> books = index.books();
        Map<String, Integer> languages = new TreeMap<>();
        Integer minYear = null, maxYear = null;
        for (BookInfo b : books.values()) {
            if (b.language() != null) languages.merge(b.language(), 1, Integer::sum);
            if (b.year() != null) {
                minYear = minYear == null ? b.year() : Math.min(minYear, b.year());
                maxYear = maxYear == null ? b.year() : Math.max(maxYear, b.year());
            }
        }
        List<Map<String, Object>> langs = new ArrayList<>();
        languages.entrySet().stream()
                .sorted(Map.Entry.<String, Integer>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()))
                .forEach(e -> {
                    Map<String, Object> lang = new LinkedHashMap<>();
                    lang.put("code", e.getKey());
                    lang.put("books", e.getValue());
                    langs.add(lang);
                });
        Map<String, Object> years = new LinkedHashMap<>();
        years.put("min", minYear);
        years.put("max", maxYear);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("books", books.size());
        body.put("languages", langs);
        body.put("years", years);
        return body;
    }

    public Map<String, Object> book(int bookId) throws Exception {
        BookInfo b = index.books().get(bookId);
        if (b == null) throw new ApiError(404, "book_not_found", "book " + bookId + " is not indexed");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", b.bookId());
        body.put("title", b.title());
        body.put("author", b.author());
        body.put("language", b.language());
        body.put("year", b.year());
        body.put("release_year", b.releaseYear());
        body.put("terms", b.terms());
        body.put("tokens", b.tokens());
        body.put("version", b.version());
        body.put("indexed_by", b.indexedBy());
        body.put("indexed_at", b.indexedAt());
        return body;
    }
}
