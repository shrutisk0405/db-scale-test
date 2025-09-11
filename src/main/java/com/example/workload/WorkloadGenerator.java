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
    // Configurable parameters (defaults; will be overridden by workload-config.xml)
    private int maxConnections = 60; // maxPoolSize
    private int copies = 5;
    private int rampUpSeconds = 30;
    private int totalDurationSeconds = 300;
    private double selectPercent = 100.0; // all operations are SELECT

    // SQL (selecting three columns from public.mobileRegistration)
    // default SQL; can be overridden by workload-config.xml
    private String sql = "SELECT orgid, \"registration number\", \"os type\" FROM \"public\".\"mobileRegistration\" WHERE orgid = ? AND \"user_b name\" = ?";

    // bind values read from workload-config.xml (each entry is [orgId, userBName])
    private final List<String[]> binds = new ArrayList<>();

    // runtime metrics
    private final AtomicLong connectionRequests = new AtomicLong(0);
    private final AtomicLong connectionAcquires = new AtomicLong(0);
    private final AtomicInteger activeWorkers = new AtomicInteger(0);
    private Instant startInstant;

    private final HikariDataSource ds;

    private final AtomicLong successCount = new AtomicLong();
    private final AtomicLong failureCount = new AtomicLong();
    private final AtomicLong totalLatencyMs = new AtomicLong();

    private final AtomicBoolean stop = new AtomicBoolean(false);

    public WorkloadGenerator(HikariDataSource ds) {
        this.ds = ds;
    }

    public void loadWorkloadConfig(String path) throws Exception {
        File f = new File(path);
        if (!f.exists()) throw new IllegalArgumentException("Workload config not found: " + path);
        DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
        DocumentBuilder db = dbf.newDocumentBuilder();
        Document doc = db.parse(f);
        Element root = doc.getDocumentElement();
        this.maxConnections = Integer.parseInt(getTextContent(root, "maxConnections"));
        this.copies = Integer.parseInt(getTextContent(root, "copies"));
        this.rampUpSeconds = Integer.parseInt(getTextContent(root, "rampUpSeconds"));
        this.totalDurationSeconds = Integer.parseInt(getTextContent(root, "totalDurationSeconds"));
        String op = getTextContent(root, "operationType");
        if (op != null && op.equalsIgnoreCase("SELECT")) this.selectPercent = 100.0;
        // read SQL override if present
        String s = getTextContent(root, "sql");
        if (s != null && !s.isEmpty()) this.sql = s.trim();

        // read binds if present: <binds><bind orgid="..." userb="..."/></binds>
        try {
            NodeList bindNodes = root.getElementsByTagName("bind");
            for (int i = 0; i < bindNodes.getLength(); i++) {
                org.w3c.dom.Element e = (org.w3c.dom.Element) bindNodes.item(i);
                String orgid = e.getAttribute("orgid");
                String userb = e.getAttribute("userb");
                if ((orgid != null && !orgid.isEmpty()) && (userb != null && !userb.isEmpty())) {
                    binds.add(new String[]{orgid, userb});
                }
            }
        } catch (Exception ignored) {}
    }

    public void run() throws InterruptedException {
        int totalWorkers = Math.min(maxConnections, maxConnections); // number of worker threads
        int threadsPerCopy = totalWorkers / Math.max(1, copies);
        if (threadsPerCopy == 0) threadsPerCopy = 1;

        System.out.println("Starting workload: totalWorkers=" + totalWorkers + " threadsPerCopy=" + threadsPerCopy);

        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
        ExecutorService workers = Executors.newFixedThreadPool(totalWorkers);

    startInstant = Instant.now();
    Instant endTime = startInstant.plusSeconds(totalDurationSeconds);

        // ramp-up schedule: start workers spaced over ramp-up seconds
        long rampIntervalMs = Math.max(1, (rampUpSeconds * 1000L) / Math.max(1, totalWorkers));

        List<ScheduledFuture<?>> scheduledStarts = new ArrayList<>();
        for (int i = 0; i < totalWorkers; i++) {
            long delay = i * rampIntervalMs;
            ScheduledFuture<?> sf = scheduler.schedule(() -> {
                workers.submit(new Worker(endTime));
            }, delay, TimeUnit.MILLISECONDS);
            scheduledStarts.add(sf);
        }

        // Also schedule a stopper at total duration in case all threads keep running
        scheduler.schedule(() -> stop.set(true), totalDurationSeconds + rampUpSeconds + 5, TimeUnit.SECONDS);

        // Periodically print live metrics
        ScheduledFuture<?> metricsPrinter = scheduler.scheduleAtFixedRate(() -> printLiveMetrics(), 5, 5, TimeUnit.SECONDS);

        // Wait until duration passes
        while (Instant.now().isBefore(endTime) && !stop.get()) {
            Thread.sleep(1000);
        }

        // Request stop and shutdown
        stop.set(true);
        System.out.println("Stopping workers...");
        workers.shutdown();
        workers.awaitTermination(30, TimeUnit.SECONDS);
        metricsPrinter.cancel(true);
        scheduler.shutdownNow();

        printMetrics();
    }

    private void printMetrics() {
        long success = successCount.get();
        long failure = failureCount.get();
        long totalOps = success + failure;
    double avgLatency = totalOps == 0 ? 0.0 : (double) totalLatencyMs.get() / (double) Math.max(1, success);
    double durationSec = startInstant == null ? 0.0 : Duration.between(startInstant, Instant.now()).toMillis() / 1000.0;
    double throughput = durationSec > 0 ? totalOps / durationSec : 0.0;
        System.out.println("===== Results =====");
        System.out.println("Successes: " + success);
        System.out.println("Failures : " + failure);
        System.out.println("Total ops: " + totalOps);
    System.out.printf("Avg latency (ms): %.2f\n", avgLatency);
    System.out.printf("Duration (s): %.2f\n", durationSec);
    System.out.printf("Throughput (ops/s): %.2f\n", throughput);
    System.out.println("Active workers (approx): " + activeWorkers.get());
    System.out.println("Connection requests: " + connectionRequests.get());
    System.out.println("Connection acquires : " + connectionAcquires.get());
        try {
            // Hikari pool stats
            com.zaxxer.hikari.pool.HikariPoolMXBean mx = ds.getHikariPoolMXBean();
            if (mx != null) {
                System.out.println("Active connections: " + mx.getActiveConnections());
                System.out.println("Idle connections  : " + mx.getIdleConnections());
                System.out.println("Total connections : " + mx.getTotalConnections());
                System.out.println("Threads awaiting connection: " + mx.getThreadsAwaitingConnection());
            }
        } catch (Exception ignored) {
        }
    }

    private void printLiveMetrics() {
        long success = successCount.get();
        long failure = failureCount.get();
        long totalOps = success + failure;
        double avgLatency = totalOps == 0 ? 0.0 : (double) totalLatencyMs.get() / (double) Math.max(1, success);
        System.out.printf("live: success=%d failure=%d total=%d avgLat=%.2f\n", success, failure, totalOps, avgLatency);
        try {
            com.zaxxer.hikari.pool.HikariPoolMXBean mx = ds.getHikariPoolMXBean();
            if (mx != null) {
                System.out.printf("pool: active=%d idle=%d total=%d awaiting=%d\n", mx.getActiveConnections(), mx.getIdleConnections(), mx.getTotalConnections(), mx.getThreadsAwaitingConnection());
            }
        } catch (Exception ignored) {
        }
    }

    private class Worker implements Runnable {
        private final Instant endTime;
        private final Random rnd = new Random();

    private final AtomicBoolean localActive = new AtomicBoolean(true);

        Worker(Instant endTime) {
            this.endTime = endTime;
        }

        @Override
        public void run() {
            activeWorkers.incrementAndGet();
            while (!stop.get() && Instant.now().isBefore(endTime)) {
                // only SELECTs in this workload
                if (rnd.nextDouble() * 100.0 <= selectPercent) {
                    // generate bind params
                    String orgId = randomOrgId();
                    String userBName = randomUserBName();
                    Instant start = Instant.now();
                    try (Connection c = ds.getConnection();
                         PreparedStatement ps = c.prepareStatement(SQL)) {
                        connectionRequests.incrementAndGet();
                        // if getConnection succeeded, count as acquisition
                        connectionAcquires.incrementAndGet();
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
            localActive.set(false);
            activeWorkers.decrementAndGet();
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
        String workloadPath = "src/main/resources/workload-config.xml";
        if (args.length > 0) workloadPath = args[0];
        HikariDataSource ds = createDataSourceFromXml(cfgPath);

        WorkloadGenerator g = new WorkloadGenerator(ds);
        try {
            g.loadWorkloadConfig(workloadPath);
        } catch (Exception e) {
            System.out.println("Could not load workload-config.xml, using defaults: " + e.getMessage());
        }

        // Prepopulate sample data if table exists and prepopulate enabled
        try {
            // naive check to see if prepopulate requested
            DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
            DocumentBuilder db = dbf.newDocumentBuilder();
            Document doc = db.parse(new File(workloadPath));
            Element root = doc.getDocumentElement();
            String pre = getTextContent(root, "prepopulate/enabled");
            String rowsStr = getTextContent(root, "prepopulate/rows");
            boolean doPre = "true".equalsIgnoreCase(pre);
            int rows = 1000;
            try { rows = Integer.parseInt(rowsStr); } catch (Exception ignored) {}
            if (doPre) {
                System.out.println("Prepopulating table with " + rows + " rows (if table exists)");
                g.prepopulate(rows);
            }
        } catch (Exception ignored) {
        }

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

    private void prepopulate(int rows) {
        // Insert simple synthetic rows into mobileRegistration if it exists
        String createSQL = "CREATE TABLE IF NOT EXISTS public.mobileRegistration (orgid text, \"registration number\" text, \"os type\" text, \"user_b name\" text)";
        String insertSQL = "INSERT INTO public.mobileRegistration(orgid, \"registration number\", \"os type\", \"user_b name\") VALUES (?, ?, ?, ?)";
        try (Connection c = ds.getConnection()) {
            try (PreparedStatement ps = c.prepareStatement(createSQL)) {
                ps.execute();
            }
            c.setAutoCommit(false);
            try (PreparedStatement ps = c.prepareStatement(insertSQL)) {
                for (int i = 0; i < rows; i++) {
                    ps.setString(1, "org_" + (1 + (i % 1000)));
                    ps.setString(2, "reg_" + i);
                    ps.setString(3, i % 2 == 0 ? "android" : "ios");
                    ps.setString(4, "user_" + (1 + (i % 5000)));
                    ps.addBatch();
                    if (i % 200 == 0) ps.executeBatch();
                }
                ps.executeBatch();
            }
            c.commit();
            System.out.println("Prepopulation complete");
        } catch (Exception e) {
            System.err.println("Prepopulate error: " + e.getMessage());
        }
    }
}
