package es.ulpgc.bigdata.searchengine;

/**
 * Starts a worker with the configuration of this node:
 *
 *   PUBLIC_HOST=192.168.1.11 CLUSTER_MEMBERS=192.168.1.11,192.168.1.12 DESIGN=shared \
 *   CONSUL_URL=http://192.168.1.10:8500 java -jar worker.jar
 */
public class WorkerApp {
    public static void main(String[] args) throws Exception {
        Worker worker = Worker.start(WorkerSettings.from(new Config()));
        Runtime.getRuntime().addShutdownHook(new Thread(worker::close, "shutdown"));
    }
}
