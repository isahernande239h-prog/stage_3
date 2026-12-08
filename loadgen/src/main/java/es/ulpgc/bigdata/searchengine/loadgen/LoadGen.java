package es.ulpgc.bigdata.searchengine.loadgen;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.reflect.TypeToken;

import java.io.BufferedWriter;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;

/**
 * Load generator for the search API (normally through the gateway).
 *
 *   java -jar loadgen.jar --url http://192.168.1.10:8080/api --queries bench/queries.txt \
 *        --concurrency 8 --warmup 10 --duration 60 --out results/run-01
 *
 * Closed loop by default (each client waits for its answer before the next request); with --rate R
 * the clients send R requests per second in total, whatever the latency (used in the fault tests so
 * the offered load doesn't drop when the system slows down).
 *
 * Writes summary.json (measurement window only), timeline.csv (one row per second for the whole run)
 * and, with --log-requests, requests.csv with the worker and request id of every request. With
 * --expected, every answer is compared with the expected results of its query.
 */
public class LoadGen {
    static final Gson GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

    /** One request. status: HTTP code, -1 timeout, 0 connection error. */
    record Sample(long startMs, double ms, int status, String worker, String requestId, boolean mismatch) {}

    public static void main(String[] args) throws Exception {
        Map<String, String> o = parse(args);
        String url = o.getOrDefault("url", "http://127.0.0.1:8080/api").replaceAll("/$", "");
        List<String> queries = o.containsKey("queries")
                ? Files.readAllLines(Path.of(o.get("queries"))).stream().map(String::trim)
                .filter(q -> !q.isEmpty() && !q.startsWith("#")).toList()
                : List.of("king england", "love", "sea ship", "letter", "war");
        int concurrency = Integer.parseInt(o.getOrDefault("concurrency", "8"));
        double rate = Double.parseDouble(o.getOrDefault("rate", "0"));
        long warmupMs = (long) (Double.parseDouble(o.getOrDefault("warmup", "5")) * 1000);
        long durationMs = (long) (Double.parseDouble(o.getOrDefault("duration", "30")) * 1000);
        int timeoutMs = Integer.parseInt(o.getOrDefault("timeout-ms", "2000"));
        int limit = Integer.parseInt(o.getOrDefault("limit", "10"));
        Path out = Path.of(o.getOrDefault("out", "loadgen-out"));
        boolean logRequests = o.containsKey("log-requests");
        Map<String, List<Integer>> expected = o.containsKey("expected")
                ? GSON.fromJson(Files.readString(Path.of(o.get("expected"))), new TypeToken<Map<String, List<Integer>>>() {}.getType())
                : null;

        HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(timeoutMs)).build();
        long start = System.currentTimeMillis();
        long measureFrom = start + warmupMs;
        long end = measureFrom + durationMs;
        List<List<Sample>> perClient = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(concurrency);
        for (int c = 0; c < concurrency; c++) {
            List<Sample> mine = new ArrayList<>();
            perClient.add(mine);
            int client = c;
            Thread t = new Thread(() -> {
                long intervalNs = rate > 0 ? (long) (1e9 * concurrency / rate) : 0;
                long next = System.nanoTime() + (intervalNs * client / concurrency);
                int k = client;
                try {
                    while (System.currentTimeMillis() < end) {
                        if (intervalNs > 0) {
                            long wait = next - System.nanoTime();
                            if (wait > 0) Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
                            next += intervalNs;
                        }
                        String q = queries.get(k % queries.size());
                        k += concurrency;
                        mine.add(send(http, url, q, limit, timeoutMs, expected));
                    }
                } catch (InterruptedException ignored) {
                    // stop
                } finally {
                    done.countDown();
                }
            }, "client-" + c);
            t.start();
        }
        done.await();

        Files.createDirectories(out);
        List<Sample> all = new ArrayList<>();
        perClient.forEach(all::addAll);
        all.sort((a, b) -> Long.compare(a.startMs(), b.startMs()));
        writeTimeline(out.resolve("timeline.csv"), all, start);
        if (logRequests) writeRequests(out.resolve("requests.csv"), all, start);
        Map<String, Object> summary = summary(all.stream().filter(s -> s.startMs() >= measureFrom && s.startMs() < end).toList(),
                durationMs / 1000.0);
        Map<String, Object> head = new LinkedHashMap<>();
        head.put("label", o.getOrDefault("label", ""));
        head.put("url", url);
        head.put("queries", queries.size());
        head.put("concurrency", concurrency);
        head.put("rate", rate);
        head.put("warmup_s", warmupMs / 1000.0);
        head.put("duration_s", durationMs / 1000.0);
        head.put("started_at", Instant.ofEpochMilli(start).toString());
        head.put("measured_from", Instant.ofEpochMilli(measureFrom).toString());
        head.putAll(summary);
        Files.writeString(out.resolve("summary.json"), GSON.toJson(head));
        System.out.println(new Gson().toJson(head));
    }

    static Sample send(HttpClient http, String url, String q, int limit, int timeoutMs,
                       Map<String, List<Integer>> expected) {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url + "/search?limit=" + limit + "&q="
                        + URLEncoder.encode(q, StandardCharsets.UTF_8)))
                .timeout(Duration.ofMillis(timeoutMs)).GET().build();
        long wall = System.currentTimeMillis();
        long t0 = System.nanoTime();
        try {
            HttpResponse<String> r = http.send(req, HttpResponse.BodyHandlers.ofString());
            double ms = (System.nanoTime() - t0) / 1e6;
            boolean mismatch = false;
            if (expected != null && r.statusCode() == 200 && expected.containsKey(q)) {
                mismatch = !expected.get(q).equals(bookIds(r.body()));
            }
            return new Sample(wall, ms, r.statusCode(), r.headers().firstValue("X-Worker-Id").orElse(null),
                    r.headers().firstValue("X-Request-Id").orElse(null), mismatch);
        } catch (HttpTimeoutException e) {
            return new Sample(wall, (System.nanoTime() - t0) / 1e6, -1, null, null, false);
        } catch (IOException e) {
            return new Sample(wall, (System.nanoTime() - t0) / 1e6, 0, null, null, false);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Sample(wall, 0, 0, null, null, false);
        }
    }

    static List<Integer> bookIds(String body) {
        List<Integer> ids = new ArrayList<>();
        JsonArray results = GSON.fromJson(body, JsonObject.class).getAsJsonArray("results");
        for (JsonElement e : results) ids.add(e.getAsJsonObject().get("book_id").getAsInt());
        return ids;
    }

    static Map<String, Object> summary(List<Sample> s, double seconds) {
        int ok = 0, timeouts = 0, connErrors = 0, httpErrors = 0, mismatches = 0;
        double[] okMs = new double[s.size()];
        Map<String, Integer> byWorker = new TreeMap<>();
        Map<String, Integer> byStatus = new TreeMap<>();
        for (Sample x : s) {
            byStatus.merge(String.valueOf(x.status()), 1, Integer::sum);
            if (x.status() == 200) {
                okMs[ok++] = x.ms();
                byWorker.merge(String.valueOf(x.worker()), 1, Integer::sum);
                if (x.mismatch()) mismatches++;
            } else if (x.status() == -1) timeouts++;
            else if (x.status() == 0) connErrors++;
            else httpErrors++;
        }
        double[] lat = Arrays.copyOf(okMs, ok);
        Arrays.sort(lat);
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("requests", s.size());
        m.put("ok", ok);
        m.put("http_errors", httpErrors);
        m.put("timeouts", timeouts);
        m.put("connection_errors", connErrors);
        m.put("mismatches", mismatches);
        m.put("throughput_ok_per_s", round(ok / seconds));
        m.put("mean_ms", round(Arrays.stream(lat).average().orElse(0)));
        m.put("p50_ms", round(pct(lat, 0.50)));
        m.put("p95_ms", round(pct(lat, 0.95)));
        m.put("p99_ms", round(pct(lat, 0.99)));
        m.put("max_ms", round(lat.length == 0 ? 0 : lat[lat.length - 1]));
        m.put("by_worker", byWorker);
        m.put("by_status", byStatus);
        return m;
    }

    static void writeTimeline(Path file, List<Sample> all, long start) throws IOException {
        Map<Long, List<Sample>> bySecond = new TreeMap<>();
        for (Sample s : all) bySecond.computeIfAbsent(s.startMs() / 1000, k -> new ArrayList<>()).add(s);
        try (BufferedWriter w = Files.newBufferedWriter(file)) {
            w.write("epoch_s,t_s,ok,http_errors,timeouts,connection_errors,mismatches,mean_ms,p95_ms,max_ms,workers\n");
            for (Map.Entry<Long, List<Sample>> e : bySecond.entrySet()) {
                List<Sample> s = e.getValue();
                double[] lat = s.stream().filter(x -> x.status() == 200).mapToDouble(Sample::ms).sorted().toArray();
                Map<String, Integer> workers = new TreeMap<>();
                s.stream().filter(x -> x.status() == 200).forEach(x -> workers.merge(String.valueOf(x.worker()), 1, Integer::sum));
                StringBuilder ws = new StringBuilder();
                workers.forEach((k, v) -> ws.append(ws.length() == 0 ? "" : ";").append(k).append(':').append(v));
                w.write(e.getKey() + "," + round((e.getKey() * 1000 - start) / 1000.0) + "," + lat.length + ","
                        + s.stream().filter(x -> x.status() > 200).count() + ","
                        + s.stream().filter(x -> x.status() == -1).count() + ","
                        + s.stream().filter(x -> x.status() == 0).count() + ","
                        + s.stream().filter(Sample::mismatch).count() + ","
                        + round(Arrays.stream(lat).average().orElse(0)) + "," + round(pct(lat, 0.95)) + ","
                        + round(lat.length == 0 ? 0 : lat[lat.length - 1]) + "," + ws + "\n");
            }
        }
    }

    static void writeRequests(Path file, List<Sample> all, long start) throws IOException {
        try (BufferedWriter w = Files.newBufferedWriter(file)) {
            w.write("epoch_ms,t_ms,status,latency_ms,worker,request_id,mismatch\n");
            for (Sample s : all) {
                w.write(s.startMs() + "," + (s.startMs() - start) + "," + s.status() + "," + round(s.ms()) + ","
                        + (s.worker() == null ? "" : s.worker()) + "," + (s.requestId() == null ? "" : s.requestId())
                        + "," + (s.mismatch() ? 1 : 0) + "\n");
            }
        }
    }

    static double pct(double[] sorted, double p) {
        if (sorted.length == 0) return 0;
        int i = (int) Math.ceil(p * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(i, sorted.length - 1))];
    }

    static double round(double v) {
        return Math.round(v * 1000) / 1000.0;
    }

    static Map<String, String> parse(String[] args) {
        Map<String, String> o = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--")) continue;
            String key = args[i].substring(2);
            boolean flag = i + 1 >= args.length || args[i + 1].startsWith("--");
            o.put(key, flag ? "true" : args[++i]);
        }
        return o;
    }
}
