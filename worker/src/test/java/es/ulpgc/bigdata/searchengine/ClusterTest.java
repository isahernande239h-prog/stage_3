package es.ulpgc.bigdata.searchengine;

import com.sun.net.httpserver.HttpServer;
import es.ulpgc.bigdata.searchengine.cluster.Document;
import es.ulpgc.bigdata.searchengine.cluster.Task;
import es.ulpgc.bigdata.searchengine.search.SearchParams;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Several workers in one JVM (each one is a real Hazelcast member, they join over TCP on
 * 127.0.0.1) and a small HTTP server that plays the part of gutenberg.org with the sample books.
 * Runs the same scenario in both designs.
 */
class ClusterTest {
    static final Path SAMPLES = Path.of("..", "sample_data", "raw");
    static final List<String> QUERIES = List.of("king england", "love", "sea ship", "letter", "war");

    @TempDir
    Path tmp;
    HttpServer mirror;
    final List<Worker> workers = new ArrayList<>();
    final String cluster = "test-" + UUID.randomUUID().toString().substring(0, 8);
    List<Integer> ids;

    @BeforeEach
    void startMirror() throws Exception {
        ids = Files.readAllLines(SAMPLES.resolveSibling("ids.txt")).stream()
                .filter(s -> !s.isBlank()).map(String::trim).map(Integer::parseInt).toList();
        mirror = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mirror.createContext("/cache/epub/", ex -> {
            String name = Path.of(ex.getRequestURI().getPath()).getFileName().toString();
            Path file = SAMPLES.resolve(name);
            byte[] body = Files.exists(file) ? Files.readAllBytes(file) : new byte[0];
            ex.sendResponseHeaders(Files.exists(file) ? 200 : 404, body.length == 0 ? -1 : body.length);
            if (body.length > 0) ex.getResponseBody().write(body);
            ex.close();
        });
        mirror.start();
    }

    @AfterEach
    void stopAll() {
        for (Worker w : workers) {
            try {
                w.close();
            } catch (Exception ignored) {
                // already crashed
            }
        }
        mirror.stop(0);
    }

    Worker startWorker(String design, String name) throws Exception {
        WorkerSettings s = new WorkerSettings(name, "test", "127.0.0.1", 0, design,
                Set.of("crawl", "index", "search"), tmp.resolve(name), cluster, List.of("127.0.0.1"), 5901, 1, 10,
                "http://127.0.0.1:" + mirror.getAddress().getPort(), 0, 2, 2, 60_000, 3, 0, true, "", 0);
        Worker w = Worker.start(s);
        workers.add(w);
        return w;
    }

    static void waitFor(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + 90_000;
        while (System.currentTimeMillis() < deadline) {
            if (condition.call()) return;
            Thread.sleep(200);
        }
        fail("timed out waiting for " + what);
    }

    @SuppressWarnings("unchecked")
    static List<Object> results(Worker w, String q) throws Exception {
        SearchParams p = new SearchParams(q, null, null, null, 0, 20);
        return (List<Object>) w.search().search(p).get("results");
    }

    @ParameterizedTest
    @ValueSource(strings = {WorkerSettings.REPLICATED, WorkerSettings.SHARED})
    void crawlsIndexesSearchesAndSurvivesAMember(String design) throws Exception {
        Worker w1 = startWorker(design, "w1");
        Worker w2 = startWorker(design, "w2");
        Worker w3 = startWorker(design, "w3");
        waitFor("3 members", () -> w3.cluster().members().size() == 3);

        // the same book submitted twice is only downloaded once
        assertEquals(12, w2.board().submit(ids).get("added"));
        assertEquals(12, w3.board().submit(ids).get("already_known"));
        waitFor("all books indexed", () -> ((Integer) w1.board().counts().get("indexed")) == 12);
        for (Worker w : List.of(w1, w2, w3)) {
            waitFor(w.settings().workerId() + " ready", () -> w.readiness().ready());
            waitFor(w.settings().workerId() + " sees 12 books", () -> w.index().books().size() == 12);
        }

        // every search worker gives the same answer, whatever node it is on
        Map<String, List<Object>> expected = new java.util.HashMap<>();
        for (String q : QUERIES) {
            expected.put(q, results(w1, q));
            assertEquals(expected.get(q), results(w2, q), q);
            assertEquals(expected.get(q), results(w3, q), q);
        }
        assertEquals(2, expected.get("king england").size());

        // a member dies without warning: no document or task is lost (1 backup), as long as the
        // backups were in sync when it happened (cluster safe)
        waitFor("cluster safe", () -> w2.cluster().hz().getPartitionService().isClusterSafe());
        w1.crash();
        waitFor("w1 out of the cluster", () -> w2.cluster().members().size() == 2);
        for (int id : ids) {
            Document d = w2.cluster().documents().get(id);
            assertNotNull(d, "document " + id);
            assertTrue(d.intact());
            assertEquals(Task.State.INDEXED, w3.cluster().tasks().get(id).state());
        }
        for (String q : QUERIES) {
            assertEquals(expected.get(q), results(w2, q), q);
            assertEquals(expected.get(q), results(w3, q), q);
        }

        // a step owned by a worker that is no longer in the cluster is taken back by the reaper
        w2.cluster().tasks().put(999_999, Task.queued(999_999, 0).claim("ghost", Long.MAX_VALUE, 0));
        waitFor("ghost task retried", () -> w2.cluster().tasks().get(999_999).state() == Task.State.FAILED);
        assertEquals("not_found", w2.cluster().tasks().get(999_999).error());
        // the same if the owner was an earlier run of a worker id that is in the cluster again
        w2.cluster().tasks().put(999_998, Task.queued(999_998, 0).claim("w2@earlier-run", Long.MAX_VALUE, 0));
        waitFor("task of the earlier w2 retried", () -> w2.cluster().tasks().get(999_998).state() == Task.State.FAILED);

        // a new worker gets the index state on its own (design A copies it, design B reads it)
        Worker w4 = startWorker(design, "w4");
        waitFor("w4 ready", () -> w4.readiness().ready());
        for (String q : QUERIES) assertEquals(expected.get(q), results(w4, q), q);
    }

    @ParameterizedTest
    @ValueSource(strings = {WorkerSettings.REPLICATED, WorkerSettings.SHARED})
    void rolesCanChangeAtRuntime(String design) throws Exception {
        Worker w1 = startWorker(design, "r1");
        Worker w2 = startWorker(design, "r2");
        waitFor("2 members", () -> w2.cluster().members().size() == 2);

        // only r2 crawls and only r1 indexes
        w1.setRoles(Set.of("index", "search"));
        w2.setRoles(Set.of("crawl"));
        assertFalse(w2.readiness().ready());
        w1.board().submit(ids.subList(0, 4));
        waitFor("4 books indexed", () -> ((Integer) w1.board().counts().get("indexed")) == 4);
        for (int id : ids.subList(0, 4)) {
            Task t = w1.cluster().tasks().get(id);
            assertEquals("r2", t.crawledBy());
            assertEquals("r1", t.indexedBy());
        }

        // now the other way round, without restarting anything
        w1.setRoles(Set.of("crawl"));
        w2.setRoles(Set.of("index", "search"));
        w2.board().submit(ids.subList(4, 8));
        waitFor("8 books indexed", () -> ((Integer) w1.board().counts().get("indexed")) == 8);
        for (int id : ids.subList(4, 8)) {
            Task t = w1.cluster().tasks().get(id);
            assertEquals("r1", t.crawledBy());
            assertEquals("r2", t.indexedBy());
        }
        waitFor("r2 ready", () -> w2.readiness().ready());
        assertEquals(8, w2.search().filters().get("books"));
    }
}
