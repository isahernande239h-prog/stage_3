package es.ulpgc.bigdata.searchengine.index;

import java.io.Serializable;

/** Metadata of an indexed book, as search returns it. */
public record BookInfo(int bookId, String title, String author, String language, Integer year,
                       Integer releaseYear, int terms, int tokens, long version, String indexedBy,
                       String indexedAt) implements Serializable {}
