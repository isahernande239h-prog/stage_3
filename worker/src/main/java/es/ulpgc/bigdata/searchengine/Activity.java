package es.ulpgc.bigdata.searchengine;

import es.ulpgc.bigdata.searchengine.web.Server;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * What this worker has done: counters per task type, the last search requests it answered and a
 * log (events.jsonl) with one line per finished crawl or index task. That log and the request ids
 * are the evidence for the node-by-task matrix.
 */
public class Activity {
    private static final Logger log = LoggerFactory.getLogger(Activity.class);
    private static final int RECENT = 200;

    private final String worker;
    private final String node;
    private final BufferedWriter events;
    private final Map<String, AtomicLong> counters = new LinkedHashMap<>();
    private final Deque<Map<String, Object>> recentSearches = new ArrayDeque<>();
    private final Deque<Map<String, Object>> recentTasks = new ArrayDeque<>();

    public Activity(String worker, String node, Path dataDir) throws IOException {
        this.worker = worker;
        this.node = node;
        Files.createDirectories(dataDir);
        this.events = Files.newBufferedWriter(dataDir.resolve("events.jsonl"), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        for (String c : List.of("crawl", "index", "search", "search_errors")) counters.put(c, new AtomicLong());
    }

    /** A finished crawl or index task. */
    public void record(String taskId, String type, int bookId, double ms) {
        counters.get(type).incrementAndGet();
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("ts", Instant.now().toString());
        e.put("worker", worker);
        e.put("node", node);
        e.put("type", type);
        e.put("task_id", taskId);
        e.put("book_id", bookId);
        e.put("ms", Math.round(ms * 10) / 10.0);
        synchronized (this) {
            remember(recentTasks, e);
            try {
                events.write(Server.GSON.toJson(e));
                events.newLine();
                events.flush();
            } catch (IOException ex) {
                log.warn("cannot write events.jsonl: {}", ex.toString());
            }
        }
    }

    public void search(String requestId, String query, int status, double ms) {
        counters.get(status < 500 ? "search" : "search_errors").incrementAndGet();
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("ts", Instant.now().toString());
        e.put("request_id", requestId);
        e.put("query", query);
        e.put("status", status);
        e.put("ms", Math.round(ms * 100) / 100.0);
        synchronized (this) {
            remember(recentSearches, e);
        }
    }

    private static void remember(Deque<Map<String, Object>> list, Map<String, Object> e) {
        if (list.size() == RECENT) list.removeFirst();
        list.addLast(e);
    }

    public Map<String, Long> counters() {
        Map<String, Long> out = new LinkedHashMap<>();
        counters.forEach((k, v) -> out.put(k, v.get()));
        return out;
    }

    public synchronized Map<String, Object> recent() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("worker", worker);
        body.put("node", node);
        body.put("counters", counters());
        body.put("tasks", new ArrayList<>(recentTasks));
        body.put("searches", new ArrayList<>(recentSearches));
        return body;
    }

    public synchronized void close() {
        try {
            events.close();
        } catch (IOException ignored) {
            // nothing to do
        }
    }
}
