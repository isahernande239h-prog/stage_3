package es.ulpgc.bigdata.searchengine.text;

/** year is the original publication year (almost never there); releaseYear is the Gutenberg one. */
public record BookMetadata(String title, String author, String language, Integer year, Integer releaseYear) {}
