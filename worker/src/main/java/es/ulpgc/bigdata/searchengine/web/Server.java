package es.ulpgc.bigdata.searchengine.web;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;
import io.javalin.Javalin;
import io.javalin.http.HttpResponseException;
import io.javalin.json.JavalinGson;
import org.eclipse.jetty.util.thread.QueuedThreadPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Javalin set-up shared by all the routes: JSON with Gson, the error format from stage 2 and
 * two headers on every response, X-Worker-Id (who answered) and X-Request-Id (taken from the
 * gateway if it sent one). The load generator stores both for every request.
 */
public final class Server {
    public static final Gson GSON = new GsonBuilder().serializeNulls().disableHtmlEscaping()
            .setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();
    private static final Logger log = LoggerFactory.getLogger(Server.class);
    private static final AtomicLong requests = new AtomicLong();

    private Server() {}

    /** httpThreads = 0 keeps Javalin's default pool (8 to 250 threads), as in stage 2. */
    public static Javalin create(String workerId, int httpThreads) {
        Javalin app = Javalin.create(c -> {
            c.showJavalinBanner = false;
            c.http.defaultContentType = "application/json";
            c.jsonMapper(new JavalinGson(GSON, false));
            if (httpThreads > 0) {
                QueuedThreadPool pool = new QueuedThreadPool(httpThreads, httpThreads, 60_000);
                pool.setName("http");
                c.jetty.threadPool = pool;
            }
        });
        app.before(ctx -> {
            String id = ctx.header("X-Request-Id");
            if (id == null || id.isBlank()) id = workerId + "-" + requests.incrementAndGet();
            ctx.attribute("request_id", id);
            ctx.header("X-Request-Id", id);
            ctx.header("X-Worker-Id", workerId);
        });

        app.exception(ApiError.class, (e, ctx) -> ctx.status(e.status()).json(e.body()));
        app.exception(Exception.class, (e, ctx) -> {
            log.error("error in {} {}", ctx.method(), ctx.path(), e);
            ctx.status(500).json(new ApiError(500, "internal_error", String.valueOf(e.getMessage())).body());
        });
        app.exception(HttpResponseException.class, (e, ctx) -> {
            String code = e.getStatus() == 404 ? "not_found" : "http_" + e.getStatus();
            ctx.status(e.getStatus()).json(new ApiError(e.getStatus(), code, e.getMessage()).body());
        });
        return app;
    }

    /** Reads a book id from the path; 400 if it isn't a positive integer. */
    public static int bookId(String raw) {
        try {
            int id = Integer.parseInt(raw);
            if (id > 0 && id <= 9_999_999) return id;
        } catch (NumberFormatException ignored) {
            // handled below
        }
        throw ApiError.invalidParameter("book_id", "book_id must be a positive integer");
    }
}
