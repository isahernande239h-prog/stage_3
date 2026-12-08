package es.ulpgc.bigdata.searchengine;

import com.hazelcast.core.HazelcastInstanceNotActiveException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * A group of threads that repeat step() while the role is active. Used by the crawler and the
 * indexer: switching a role on or off at runtime is just start()/stop().
 */
public abstract class RoleLoop {
    private static final Logger log = LoggerFactory.getLogger(RoleLoop.class);

    private final String name;
    private final int threads;
    private final List<Thread> running = new ArrayList<>();
    private volatile boolean active;

    protected RoleLoop(String name, int threads) {
        this.name = name;
        this.threads = threads;
    }

    protected abstract void step() throws Exception;

    public synchronized void start() {
        if (active) return;
        active = true;
        for (int i = 0; i < threads; i++) {
            Thread t = new Thread(this::loop, name + "-" + i);
            t.setDaemon(true);
            t.start();
            running.add(t);
        }
        log.info("role {} started ({} threads)", name, threads);
    }

    /** Waits for the current steps to finish, so no claim is left half done. */
    public synchronized void stop() {
        if (!active) return;
        active = false;
        for (Thread t : running) {
            try {
                t.join(30_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        running.clear();
        log.info("role {} stopped", name);
    }

    public boolean active() {
        return active;
    }

    public int threads() {
        return threads;
    }

    private void loop() {
        while (active) {
            try {
                step();
            } catch (InterruptedException e) {
                return;
            } catch (HazelcastInstanceNotActiveException e) {
                return;   // shutting down
            } catch (Exception e) {
                log.warn("{}: {}", name, e.toString());
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ie) {
                    return;
                }
            }
        }
    }
}
