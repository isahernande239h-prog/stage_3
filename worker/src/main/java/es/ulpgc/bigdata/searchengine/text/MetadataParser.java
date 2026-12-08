package es.ulpgc.bigdata.searchengine.text;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Gets title, author, language and years from the Gutenberg header (stage 1 rules). */
public final class MetadataParser {
    private static final Pattern FIELD = Pattern.compile("^([A-Za-z][A-Za-z -]*):[ \\t]*(.*)$", Pattern.DOTALL);
    private static final Pattern YEAR = Pattern.compile("(?<![0-9])[0-9]{4}(?![0-9])");
    private static final Pattern SPACES = Pattern.compile("[ \\t]+");
    private static final Pattern LANG_SPLIT = Pattern.compile(",|;| and ", Pattern.CASE_INSENSITIVE);
    private static final Map<String, String> LANGUAGES = loadLanguages();

    private MetadataParser() {}

    public static BookMetadata parse(String header) {
        Map<String, List<List<String>>> fields = fields(header);

        String title = null;
        if (fields.containsKey("title")) {
            title = nullIfEmpty(String.join(" ", nonEmpty(fields.get("title").get(0))));
        }

        List<String> authors = new ArrayList<>();
        for (List<String> value : fields.getOrDefault("author", List.of())) authors.addAll(nonEmpty(value));
        String author = nullIfEmpty(String.join("; ", authors));

        String language = null;
        if (fields.containsKey("language")) {
            String first = LANG_SPLIT.split(String.join(" ", fields.get("language").get(0)), -1)[0];
            language = LANGUAGES.get(clean(first).toLowerCase());
        }

        Integer year = null;
        if (fields.containsKey("original publication")) {
            Matcher m = YEAR.matcher(String.join(" ", fields.get("original publication").get(0)));
            while (m.find()) year = Integer.parseInt(m.group());
        }

        Integer releaseYear = null;
        if (fields.containsKey("release date")) {
            String text = String.join(" ", fields.get("release date").get(0)).replaceAll("\\[[^\\]]*\\]", "");
            Matcher m = YEAR.matcher(text);
            if (m.find()) releaseYear = Integer.parseInt(m.group());
        }
        return new BookMetadata(title, author, language, year, releaseYear);
    }

    /** lowercase field name -> list of values; each value = first line + continuation lines. */
    static Map<String, List<List<String>>> fields(String header) {
        Map<String, List<List<String>>> fields = new LinkedHashMap<>();
        List<String> current = null;
        for (String line : header.split("\n", -1)) {
            boolean indented = !line.isEmpty() && (line.charAt(0) == ' ' || line.charAt(0) == '\t');
            if (indented && current != null && !clean(line).isEmpty()) {
                current.add(clean(line));
                continue;
            }
            Matcher m = FIELD.matcher(line);
            if (m.matches()) {
                current = new ArrayList<>();
                current.add(clean(m.group(2)));
                fields.computeIfAbsent(m.group(1).toLowerCase(), k -> new ArrayList<>()).add(current);
            } else {
                current = null;
            }
        }
        return fields;
    }

    private static String clean(String s) {
        String collapsed = SPACES.matcher(s).replaceAll(" ");
        int start = 0, end = collapsed.length();
        while (start < end && collapsed.charAt(start) == ' ') start++;
        while (end > start && collapsed.charAt(end - 1) == ' ') end--;
        return collapsed.substring(start, end);
    }

    private static List<String> nonEmpty(List<String> values) {
        return values.stream().filter(v -> !v.isEmpty()).toList();
    }

    private static String nullIfEmpty(String s) {
        return s.isEmpty() ? null : s;
    }

    private static Map<String, String> loadLanguages() {
        Map<String, String> table = new HashMap<>();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(
                MetadataParser.class.getResourceAsStream("/languages.tsv"), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                if (line.isBlank() || line.startsWith("#")) continue;
                String[] parts = line.split("\t");
                table.put(parts[0].trim(), parts[1].trim());
            }
        } catch (IOException | NullPointerException e) {
            throw new IllegalStateException("languages.tsv is missing", e);
        }
        return Map.copyOf(table);
    }
}
