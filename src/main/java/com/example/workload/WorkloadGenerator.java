package com.example.workload;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.File;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * WorkloadGenerator - single-file workload generator demonstrating:
 * - HikariCP config from XML
 * - Multi-threaded workers (copies, ramp-up, duration)
 * - PreparedStatement with bind variables
 * - Metrics (success, failures, avg latency)
 *
 * Note: Update src/main/resources/hikari-config.xml with real DB credentials before running.
 */
public class WorkloadGenerator {
    // Configurable parameters (as requested)
    private static final int MAX_CONNECTIONS = 60; // maxPoolSize
    private static final int COPIES = 5;
    private static final int RAMPUP_SECONDS = 30;
    private static final int TOTAL_DURATION_SECONDS = 300;
    private static final double SELECT_PERCENT = 100.0; // all operations are SELECT

    // SQL (selecting three columns from public.mobileRegistration)
    private static final String SQL = "SELECT orgid, \"registration number\", \"os type\" FROM \"public\".\"mobileRegistration\" WHERE orgid = ? AND \"user_b name\" = ?";

    private final HikariDataSource ds;

    private final AtomicLong successCount = new AtomicLong();
    private final AtomicLong failureCount = new AtomicLong();
    private final AtomicLong totalLatencyMs = new AtomicLong();

    private final AtomicBoolean stop = new AtomicBoolean(false);

    public WorkloadGenerator(HikariDataSource ds) {
        this.ds = ds;
    }

    public void run() throws InterruptedException {
        int totalWorkers = MAX_CONNECTIONS; // we'll spawn as many worker threads as pool size
        int threadsPerCopy = totalWorkers / COPIES;
        if (threadsPerCopy == 0) threadsPerCopy = 1;

        System.out.println("Starting workload: totalWorkers=" + totalWorkers + " threadsPerCopy=" + threadsPerCopy);

        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        ExecutorService workers = Executors.newFixedThreadPool(totalWorkers);

        Instant endTime = Instant.now().plusSeconds(TOTAL_DURATION_SECONDS);

        // ramp-up schedule: start workers spaced over ramp-up seconds
        long rampIntervalMs = Math.max(1, (RAMPUP_SECONDS * 1000L) / Math.max(1, totalWorkers));

        List<ScheduledFuture<?>> scheduledStarts = new ArrayList<>();
        int started = 0;
        for (int i = 0; i < totalWorkers; i++) {
            long delay = i * rampIntervalMs;
            ScheduledFuture<?> sf = scheduler.schedule(() -> {
                workers.submit(new Worker(endTime));
            }, delay, TimeUnit.MILLISECONDS);
            scheduledStarts.add(sf);
            started++;
        }

        // Also schedule a stopper at total duration in case all threads keep running
        scheduler.schedule(() -> stop.set(true), TOTAL_DURATION_SECONDS + RAMPUP_SECONDS + 5, TimeUnit.SECONDS);

        // Wait until duration passes
        while (Instant.now().isBefore(endTime) && !stop.get()) {
            Thread.sleep(1000);
        }

        // Request stop and shutdown
        stop.set(true);
        System.out.println("Stopping workers...");
        workers.shutdown();
        workers.awaitTermination(30, TimeUnit.SECONDS);
        scheduler.shutdownNow();

        printMetrics();
    }

    private void printMetrics() {
        long success = successCount.get();
        long failure = failureCount.get();
        long totalOps = success + failure;
        double avgLatency = totalOps == 0 ? 0.0 : (double) totalLatencyMs.get() / (double) success;
        System.out.println("===== Results =====");
        System.out.println("Successes: " + success);
        System.out.println("Failures : " + failure);
        System.out.println("Total ops: " + totalOps);
        System.out.printf("Avg latency (ms): %.2f\n", avgLatency);
    }

    private class Worker implements Runnable {
        private final Instant endTime;
        private final Random rnd = new Random();

        Worker(Instant endTime) {
            this.endTime = endTime;
        }

        @Override
        public void run() {
            while (!stop.get() && Instant.now().isBefore(endTime)) {
                // only SELECTs in this workload
                if (rnd.nextDouble() * 100.0 <= SELECT_PERCENT) {
                    // generate bind params
                    String orgId = randomOrgId();
                    String userBName = randomUserBName();
                    Instant start = Instant.now();
                    try (Connection c = ds.getConnection();
                         PreparedStatement ps = c.prepareStatement(SQL)) {
                        ps.setString(1, orgId);
                        ps.setString(2, userBName);
                        try (ResultSet rs = ps.executeQuery()) {
                            // lightly iterate resultset
                            while (rs.next()) {
                                rs.getString(1);
                                rs.getString(2);
                                rs.getString(3);
                            }
                        }
                        long lat = Duration.between(start, Instant.now()).toMillis();
                        successCount.incrementAndGet();
                        totalLatencyMs.addAndGet(lat);
                    } catch (Exception e) {
                        failureCount.incrementAndGet();
                        // Log minimally
                        System.err.println("Worker error: " + e.getMessage());
                    }
                }
            }
        }

        private String randomOrgId() {
            // simple random org id generator; replace with realistic distribution or dataset
            return "org_" + (1 + rnd.nextInt(1000));
        }

        private String randomUserBName() {
            int n = 1 + rnd.nextInt(5000);
            return "user_" + n;
        }
    }

    private static HikariDataSource createDataSourceFromXml(String path) throws Exception {
        File f = new File(path);
        if (!f.exists()) throw new IllegalArgumentException("Config file not found: " + path);
        DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
        DocumentBuilder db = dbf.newDocumentBuilder();
        Document doc = db.parse(f);
        Element root = doc.getDocumentElement();
        String jdbcUrl = getTextContent(root, "jdbcUrl");
        String username = getTextContent(root, "username");
        String password = getTextContent(root, "password");
        String maxPool = getTextContent(root, "maximumPoolSize");

        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(jdbcUrl);
        cfg.setUsername(username);
        cfg.setPassword(password);
        if (maxPool != null && !maxPool.isEmpty()) cfg.setMaximumPoolSize(Integer.parseInt(maxPool));
        // other optional settings
        String minIdle = getTextContent(root, "minimumIdle");
        if (minIdle != null && !minIdle.isEmpty()) cfg.setMinimumIdle(Integer.parseInt(minIdle));
        String connTimeout = getTextContent(root, "connectionTimeoutMs");
        if (connTimeout != null && !connTimeout.isEmpty()) cfg.setConnectionTimeout(Long.parseLong(connTimeout));
        String idleTimeout = getTextContent(root, "idleTimeoutMs");
        if (idleTimeout != null && !idleTimeout.isEmpty()) cfg.setIdleTimeout(Long.parseLong(idleTimeout));
        String maxLife = getTextContent(root, "maxLifetimeMs");
        if (maxLife != null && !maxLife.isEmpty()) cfg.setMaxLifetime(Long.parseLong(maxLife));

        return new HikariDataSource(cfg);
    }

    private static String getTextContent(Element root, String tag) {
        try {
            return root.getElementsByTagName(tag).item(0).getTextContent().trim();
        } catch (Exception e) {
            return null;
        }
    }

    public static void main(String[] args) throws Exception {
        String cfgPath = "src/main/resources/hikari-config.xml";
        if (args.length > 0) cfgPath = args[0];
        HikariDataSource ds = createDataSourceFromXml(cfgPath);

        WorkloadGenerator g = new WorkloadGenerator(ds);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutdown requested");
            g.stop.set(true);
            try {
                ds.close();
            } catch (Exception ignored) {
            }
        }));

        g.run();
        ds.close();
    }
}
