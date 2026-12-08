package es.ulpgc.bigdata.searchengine.text;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Stage 1 tokenizer: lowercase, runs of Unicode letters, at least 2 characters and no
 * stop words. Search uses the same one so the query is handled the same way as the books.
 */
public final class Tokenizer {
    public static final Set<String> STOPWORDS = loadStopwords();

    private Tokenizer() {}

    public static List<String> tokenize(String text) {
        List<String> tokens = new ArrayList<>();
        forEachToken(text, tokens::add);
        return tokens;
    }

    public static Map<String, Integer> termFrequencies(String text) {
        Map<String, Integer> tf = new HashMap<>();
        forEachToken(text, t -> tf.merge(t, 1, Integer::sum));
        return tf;
    }

    private static void forEachToken(String text, java.util.function.Consumer<String> out) {
        String lower = text.toLowerCase(Locale.ROOT);
        int i = 0, n = lower.length();
        while (i < n) {
            int cp = lower.codePointAt(i);
            if (!Character.isLetter(cp)) {
                i += Character.charCount(cp);
                continue;
            }
            int start = i, letters = 0;
            while (i < n) {
                cp = lower.codePointAt(i);
                if (!Character.isLetter(cp)) break;
                i += Character.charCount(cp);
                letters++;
            }
            if (letters >= 2) {
                String token = lower.substring(start, i);
                if (!STOPWORDS.contains(token)) out.accept(token);
            }
        }
    }

    private static Set<String> loadStopwords() {
        Set<String> words = new HashSet<>();
        try (BufferedReader r = new BufferedReader(new InputStreamReader(
                Tokenizer.class.getResourceAsStream("/stopwords.txt"), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                if (!line.isBlank()) words.add(line.trim());
            }
        } catch (IOException | NullPointerException e) {
            throw new IllegalStateException("stopwords.txt is missing", e);
        }
        return Set.copyOf(words);
    }
}
