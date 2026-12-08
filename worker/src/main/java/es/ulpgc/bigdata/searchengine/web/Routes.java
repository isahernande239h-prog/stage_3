package es.ulpgc.bigdata.searchengine.web;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.hazelcast.cluster.Member;
import es.ulpgc.bigdata.searchengine.Worker;
import es.ulpgc.bigdata.searchengine.WorkerSettings;
import es.ulpgc.bigdata.searchengine.cluster.Document;
import es.ulpgc.bigdata.searchengine.cluster.Task;
import es.ulpgc.bigdata.searchengine.index.BookInfo;
import es.ulpgc.bigdata.searchengine.index.IndexBackend;
import es.ulpgc.bigdata.searchengine.search.SearchParams;
import io.javalin.Javalin;
import io.javalin.http.Context;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * HTTP routes of a worker.
 *
 * Public (the gateway forwards /api/... to them): GET /search, /search/filters, /books/{id}.
 * Internal (not reachable through the gateway): everything under /internal, used by Consul,
 * by the scripts of the experiments and to assign roles.
 */
public final class Routes {
    private Routes() {}

    public static Javalin create(Worker w) {
        WorkerSettings s = w.settings();
        Javalin app = Server.create(s.workerId(), s.httpThreads());

        // public search API (same contract as in stage 2)
        app.get("/search", ctx -> {
            long t0 = System.nanoTime();
            int status = 200;
            try {
                requireSearchRole(w);
                ctx.json(w.search().search(SearchParams.from(ctx)));
            } catch (ApiError e) {
                status = e.status();
                throw e;
            } catch (Exception e) {
                status = 500;
                throw e;
            } finally {
                w.activity().search(ctx.attribute("request_id"), ctx.queryParam("q"), status,
                        (System.nanoTime() - t0) / 1e6);
            }
        });
        app.get("/search/filters", ctx -> {
            requireSearchRole(w);
            ctx.json(w.search().filters());
        });
        app.get("/books/{book_id}", ctx -> {
            requireSearchRole(w);
            ctx.json(w.search().book(Server.bookId(ctx.pathParam("book_id"))));
        });

        // health: alive (the process answers) and ready (it can serve the published index)
        app.get("/internal/health", ctx -> {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("status", "up");
            body.put("worker", s.workerId());
            body.put("node", s.node());
            body.put("pid", ProcessHandle.current().pid());
            ctx.json(body);
        });
        app.get("/internal/ready", ctx -> {
            IndexBackend.Readiness r = w.readiness();
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("ready", r.ready());
            body.put("reason", r.reason());
            body.put("worker", s.workerId());
            body.put("design", s.design());
            body.putAll(r.details());
            ctx.status(r.ready() ? 200 : 503).json(body);
        });
        app.get("/internal/status", ctx -> ctx.json(w.status()));
        app.get("/internal/members", ctx -> ctx.json(w.cluster().members()));
        app.get("/internal/placement", ctx -> ctx.json(w.cluster().placement()));
        app.get("/internal/activity", ctx -> ctx.json(w.activity().recent()));
        app.get("/internal/metrics", ctx -> ctx.json(metrics(w)));

        // roles (the assignment mechanism)
        app.put("/internal/roles", ctx -> {
            Set<String> roles = WorkerSettings.parseRoles(String.join(",", stringList(ctx, "roles")));
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("worker", s.workerId());
            body.put("roles", w.setRoles(roles));
            ctx.json(body);
        });

        // work
        app.post("/internal/tasks", ctx -> {
            List<Integer> ids = new ArrayList<>();
            for (String raw : stringList(ctx, "book_ids")) ids.add(Server.bookId(raw));
            if (ids.isEmpty()) throw ApiError.invalidParameter("book_ids", "book_ids must be a non-empty list");
            if (ids.size() > 100_000) throw ApiError.invalidParameter("book_ids", "at most 100000 books per request");
            ctx.status(202).json(w.board().submit(ids));
        });
        app.get("/internal/tasks", ctx -> ctx.json(w.board().counts()));
        app.get("/internal/tasks/all", ctx -> ctx.json(new ArrayList<>(w.cluster().tasks().values())));
        app.get("/internal/tasks/{book_id}", ctx -> {
            int id = Server.bookId(ctx.pathParam("book_id"));
            Task t = w.cluster().tasks().get(id);
            if (t == null) throw new ApiError(404, "task_not_found", "no task for book " + id);
            ctx.json(t);
        });
        app.get("/internal/documents/{book_id}", ctx -> ctx.json(document(w, Server.bookId(ctx.pathParam("book_id")))));
        app.get("/internal/index/summary", ctx -> ctx.json(indexSummary(w)));
        app.get("/internal/published", ctx -> ctx.json(Map.of("books", w.cluster().published().size())));
        app.get("/internal/published/all", ctx -> ctx.json(new LinkedHashMap<>(w.cluster().published())));
        return app;
    }

    private static void requireSearchRole(Worker w) {
        if (!w.roles().contains("search")) {
            throw new ApiError(503, "role_disabled", "the search role is off on " + w.settings().workerId());
        }
    }

    /** Document metadata (not the text), whether it still matches its checksum and where it is stored. */
    private static Map<String, Object> document(Worker w, int bookId) {
        Document d = w.cluster().documents().get(bookId);
        if (d == null) throw new ApiError(404, "document_not_found", "no document for book " + bookId);
        Member owner = w.cluster().hz().getPartitionService().getPartition(bookId).getOwner();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("book_id", d.bookId());
        body.put("raw_sha256", d.rawSha256());
        body.put("content_sha256", d.contentSha256());
        body.put("intact", d.intact());
        body.put("raw_bytes", d.rawBytes());
        body.put("crawled_by", d.crawledBy());
        body.put("crawled_at", d.crawledAt());
        body.put("partition", w.cluster().hz().getPartitionService().getPartition(bookId).getPartitionId());
        body.put("owner", owner == null ? null : owner.getAttribute("worker"));
        return body;
    }

    /**
     * What this worker can see of the index: books, tokens, postings and a digest of the
     * (book, version, terms, tokens) list. Two backends with the same digest serve the same state.
     */
    private static Map<String, Object> indexSummary(Worker w) throws Exception {
        long tokens = 0, postings = 0;
        StringBuilder sb = new StringBuilder();
        for (BookInfo b : new java.util.TreeMap<>(w.index().books()).values()) {
            tokens += b.tokens();
            postings += b.terms();
            sb.append(b.bookId()).append(':').append(b.terms()).append(':').append(b.tokens()).append('\n');
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("worker", w.settings().workerId());
        body.put("design", w.settings().design());
        body.put("books", w.index().books().size());
        body.put("tokens", tokens);
        body.put("postings", postings);
        body.put("digest", Document.sha256(sb.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8)).substring(0, 16));
        return body;
    }

    private static Map<String, Object> metrics(Worker w) {
        var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        var mem = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("worker", w.settings().workerId());
        body.put("ts_ms", System.currentTimeMillis());
        body.put("process_cpu", round(os.getProcessCpuLoad()));
        body.put("system_cpu", round(os.getCpuLoad()));
        body.put("cpus", os.getAvailableProcessors());
        body.put("heap_used_MB", round(mem.getUsed() / 1e6));
        body.put("heap_committed_MB", round(mem.getCommitted() / 1e6));
        body.put("rss_MB", rssMb());
        body.put("threads", ManagementFactory.getThreadMXBean().getThreadCount());
        body.put("done", w.activity().counters());
        return body;
    }

    /** Resident memory of the process; only Linux exposes it this way (null elsewhere). */
    private static Double rssMb() {
        try {
            for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
                if (line.startsWith("VmRSS:")) return round(Long.parseLong(line.replaceAll("[^0-9]", "")) / 1e3);
            }
        } catch (Exception ignored) {
            // not Linux
        }
        return null;
    }

    /** Reads {"<field>": [...]} from the body, accepting numbers or strings in the list. */
    private static List<String> stringList(Context ctx, String field) {
        JsonElement value;
        try {
            JsonObject body = Server.GSON.fromJson(ctx.body(), JsonObject.class);
            value = body == null ? null : body.get(field);
        } catch (JsonParseException | IllegalStateException e) {
            throw ApiError.invalidParameter(field, "the body must be JSON like {\"" + field + "\": [...]}");
        }
        if (value == null || !value.isJsonArray()) {
            throw ApiError.invalidParameter(field, field + " must be a list");
        }
        List<String> out = new ArrayList<>();
        for (JsonElement e : (JsonArray) value) out.add(e.getAsString());
        return out;
    }

    private static double round(double v) {
        return Math.round(v * 1000) / 1000.0;
    }
}
