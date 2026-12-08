package es.ulpgc.bigdata.searchengine.search;

import es.ulpgc.bigdata.searchengine.web.ApiError;
import io.javalin.http.Context;

import java.util.Locale;

/** Already validated parameters of GET /search. Rules in api/openapi.yaml. */
public record SearchParams(String q, String author, String language, Integer year, int offset, int limit) {
    public static final int DEFAULT_LIMIT = 20;
    public static final int MAX_LIMIT = 100;
    public static final int MAX_OFFSET = 10_000;

    public static SearchParams from(Context ctx) {
        String q = ctx.queryParam("q");
        if (q == null || q.isBlank()) throw ApiError.invalidParameter("q", "q is required and cannot be empty");
        if (q.length() > 500) throw ApiError.invalidParameter("q", "q must be at most 500 characters");

        String author = optional(ctx, "author");
        if (author != null && author.length() > 200) {
            throw ApiError.invalidParameter("author", "author must be at most 200 characters");
        }

        String language = optional(ctx, "language");
        if (language != null) {
            if (!language.matches("[A-Za-z]{2,3}")) {
                throw ApiError.invalidParameter("language", "language must be an ISO 639 code of 2 or 3 letters (e.g. en)");
            }
            language = language.toLowerCase(Locale.ROOT);
        }

        Integer year = null;
        String rawYear = optional(ctx, "year");
        if (rawYear != null) {
            if (!rawYear.matches("[0-9]{4}")) throw ApiError.invalidParameter("year", "year must have 4 digits (YYYY)");
            year = Integer.parseInt(rawYear);
        }

        int offset = integer(ctx, "offset", 0, 0, MAX_OFFSET);
        int limit = integer(ctx, "limit", DEFAULT_LIMIT, 1, MAX_LIMIT);
        return new SearchParams(q.trim(), author, language, year, offset, limit);
    }

    private static String optional(Context ctx, String name) {
        String value = ctx.queryParam(name);
        if (value == null) return null;
        if (value.isBlank()) throw ApiError.invalidParameter(name, name + " cannot be empty");
        return value.trim();
    }

    private static int integer(Context ctx, String name, int def, int min, int max) {
        String raw = ctx.queryParam(name);
        if (raw == null) return def;
        try {
            int value = Integer.parseInt(raw.trim());
            if (value >= min && value <= max) return value;
        } catch (NumberFormatException ignored) {
            // handled below
        }
        throw ApiError.invalidParameter(name, name + " must be an integer between " + min + " and " + max);
    }
}
