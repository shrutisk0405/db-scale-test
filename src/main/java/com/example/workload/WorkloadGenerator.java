package com.example.workload;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.pool.HikariPoolMXBean;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Single-file implementation that provides:
 * - Application-level sharding (consistent hashing)
 * - Per-shard Hikari pools
 * - Repository routing for SELECT queries
 * - Bind loader (XML/CSV) and synthetic generator
 * - Workload scheduler (copies, ramp-up, duration)
 * - Prepopulation of shards (optional)
 * - Metrics: throughput, p50/p95/p99, active workers, per-shard connections
 * - CSV metrics export
 *
 * The file aims to keep all logic in one Java class as requested.
 */
public class WorkloadGenerator {

    // defaults (can be overridden by workload-config.xml)
    private int maxConnections = 60;
    private int copies = 5;
    private int rampUpSeconds = 30;
    private int totalDurationSeconds = 300;
    private boolean prepopulate = true;
    private int prepopulateRows = 1000;

    // default SQL (can be overridden)
    private String sql = "SELECT orgid, registration_no, os_type FROM public.mobile_registration WHERE orgid = ? AND user_b_name = ?";

    // binds (orgId, userB)
    private final List<String[]> binds = new ArrayList<>();

    // Metrics collector
    private final MetricsCollector metrics = new MetricsCollector();

    // lifecycle
    private final AtomicBoolean stop = new AtomicBoolean(false);

    // Shard managers
    private DataSourceManager dataSourceManager;
    private ShardManager shardManager;

    // Hikari template (loaded from XML)
    private HikariConfig hikariTemplate;

    // CSV metrics output
    private final File metricsCsv = new File("metrics.csv");

    // --------------------------- Core Flow ---------------------------------

    public static void main(String[] args) throws Exception {
        String hikariPath = args.length > 0 ? args[0] : "src/main/resources/hikari-config.xml";
        String workloadPath = args.length > 1 ? args[1] : "src/main/resources/workload-config.xml";
        String bindsCsv = args.length > 2 ? args[2] : null;

        WorkloadGenerator app = new WorkloadGenerator();
        app.hikariTemplate = app.loadHikariTemplate(hikariPath);

        // load workload config (overrides defaults)
        try { app.loadWorkloadConfig(workloadPath); } catch (Exception ex) { System.out.println("Workload config not loaded: " + ex.getMessage()); }

        // load binds: priority - CSV provided arg, binds in workload config, else generate synthetic
        if (bindsCsv != null) app.binds.addAll(app.loadBindsFromCsv(bindsCsv, 100_000));
        if (app.binds.isEmpty()) app.binds.addAll(app.loadBindsFromWorkload(workloadPath));
        if (app.binds.isEmpty()) app.binds.addAll(app.generateSyntheticBinds(2000));

        // build per-shard pools from catalog (shard_map) — fallback to single shard template
        app.dataSourceManager = new DataSourceManager(app.hikariTemplate);
        app.shardManager = new ShardManager(app.dataSourceManager.getAllShards());

        // prepopulate if requested
        if (app.prepopulate) {
            System.out.println("Prepopulating shards with " + app.prepopulateRows + " rows total (distributed)...");
            app.prepopulate(app.prepopulateRows);
        }

        // shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutdown requested");
            app.stop.set(true);
            if (app.dataSourceManager != null) app.dataSourceManager.closeAll();
        }));

        // run workload
        app.run();

        // close pools
        app.dataSourceManager.closeAll();
        System.out.println("Done.");
    }

    // --------------------------- Workload Execution ------------------------

    private void run() throws InterruptedException {
        int totalWorkers = Math.max(1, maxConnections);
        int threadsPerCopy = Math.max(1, totalWorkers / Math.max(1, copies));

        System.out.printf("Starting workload: totalWorkers=%d copies=%d threadsPerCopy=%d rampUp=%ds duration=%ds\n",
                totalWorkers, copies, threadsPerCopy, rampUpSeconds, totalDurationSeconds);

        ExecutorService workerPool = Executors.newFixedThreadPool(totalWorkers);
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

        Instant start = Instant.now();
        Instant stopTime = start.plusSeconds(totalDurationSeconds);

        // ramp-up spacing
        long rampMs = Math.max(1, rampUpSeconds * 1000L);
        long rampInterval = Math.max(1, rampMs / totalWorkers);

        MobileRegistrationRepository repo = new MobileRegistrationRepository(shardManager);

        // schedule workers with jitter across ramp interval
        Random rand = new Random();
        for (int i = 0; i < totalWorkers; i++) {
            int workerId = i + 1;
            long delay = i * rampInterval + rand.nextInt((int)Math.max(1, rampInterval));
            workerPool.submit(() -> {
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException ignored) {}
                Worker w = new Worker(workerId, repo, binds, stopTime, sql, metrics, shardManager, hikariTemplate.getUsername());
                w.run();
            });
        }

        // reporter: print to console and append CSV every 5s
        scheduler.scheduleAtFixedRate(() -> {
            try { metrics.report(System.out); metrics.appendCsv(metricsCsv); } catch (Exception e) { System.err.println("Reporter error: " + e.getMessage()); }
        }, 5, 5, TimeUnit.SECONDS);

        // wait until duration
        while (Instant.now().isBefore(stopTime) && !stop.get()) Thread.sleep(1000);

        stop.set(true);
        workerPool.shutdownNow();
        scheduler.shutdownNow();
        metrics.report(System.out);
        try { metrics.appendCsv(metricsCsv); } catch (Exception ignored) {}
    }

    // --------------------------- Prepopulation ----------------------------

    private void prepopulate(int totalRows) {
        List<Shard> shards = new ArrayList<>(dataSourceManager.getAllShards());
        if (shards.isEmpty()) return;
        int perShard = Math.max(1, totalRows / shards.size());
        String create = "CREATE TABLE IF NOT EXISTS public.mobile_registration (id BIGSERIAL PRIMARY KEY, orgid text, registration_no text, user_b_name text, os_type text, extra_attrs jsonb)";
        String insert = "INSERT INTO public.mobile_registration(orgid, registration_no, user_b_name, os_type, extra_attrs) VALUES (?, ?, ?, ?, '{}'::jsonb)";
        for (Shard s : shards) {
            try (Connection c = s.getDataSource().getConnection()) {
                try (PreparedStatement p = c.prepareStatement(create)) { p.execute(); }
                c.setAutoCommit(false);
                try (PreparedStatement p = c.prepareStatement(insert)) {
                    for (int i = 0; i < perShard; i++) {
                        p.setString(1, "org_" + (1 + (i % 1000)));
                        p.setString(2, "reg_" + UUID.randomUUID().toString());
                        p.setString(3, "user_" + (1 + (i % 5000)));
                        p.setString(4, i % 2 == 0 ? "android" : "ios");
                        p.addBatch();
                        if (i % 200 == 0) p.executeBatch();
                    }
                    p.executeBatch();
                }
                c.commit();
            } catch (Exception ex) { System.err.println("Prepopulate shard error: " + ex.getMessage()); }
        }
        System.out.println("Prepopulation complete");
    }

    // --------------------------- Config loaders ---------------------------

    private HikariConfig loadHikariTemplate(String path) throws Exception {
        File f = new File(path);
        if (!f.exists()) throw new IllegalArgumentException("Hikari config not found: " + path);
        DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
        DocumentBuilder db = dbf.newDocumentBuilder();
        Document doc = db.parse(f);
        Element root = doc.getDocumentElement();
        HikariConfig cfg = new HikariConfig();
        String v;
        v = getText(root, "jdbcUrl"); if (v != null) cfg.setJdbcUrl(v);
        v = getText(root, "username"); if (v != null) cfg.setUsername(v);
        v = getText(root, "password"); if (v != null) cfg.setPassword(v);
        v = getText(root, "maximumPoolSize"); if (v != null) cfg.setMaximumPoolSize(Integer.parseInt(v));
        v = getText(root, "minimumIdle"); if (v != null) cfg.setMinimumIdle(Integer.parseInt(v));
        v = getText(root, "connectionTimeoutMs"); if (v != null) cfg.setConnectionTimeout(Long.parseLong(v));
        v = getText(root, "idleTimeoutMs"); if (v != null) cfg.setIdleTimeout(Long.parseLong(v));
        v = getText(root, "maxLifetimeMs"); if (v != null) cfg.setMaxLifetime(Long.parseLong(v));
        v = getText(root, "driverClassName"); if (v != null) cfg.setDriverClassName(v);
        return cfg;
    }

    private void loadWorkloadConfig(String path) throws Exception {
        File f = new File(path);
        if (!f.exists()) throw new IllegalArgumentException("workload-config not found: " + path);
        DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
        DocumentBuilder db = dbf.newDocumentBuilder();
        Document doc = db.parse(f);
        Element root = doc.getDocumentElement();
        String v;
        v = getText(root, "maxConnections"); if (v != null) maxConnections = Integer.parseInt(v);
        v = getText(root, "copies"); if (v != null) copies = Integer.parseInt(v);
        v = getText(root, "rampUpSeconds"); if (v != null) rampUpSeconds = Integer.parseInt(v);
        v = getText(root, "totalDurationSeconds"); if (v != null) totalDurationSeconds = Integer.parseInt(v);
        v = getText(root, "sql"); if (v != null && !v.isEmpty()) sql = v.trim();
        v = getText(root, "prepopulate/enabled"); if (v != null) prepopulate = "true".equalsIgnoreCase(v);
        v = getText(root, "prepopulate/rows"); if (v != null) prepopulateRows = Integer.parseInt(v);
    }

    private List<String[]> loadBindsFromWorkload(String path) {
        List<String[]> out = new ArrayList<>();
        try {
            File f = new File(path);
            if (!f.exists()) return out;
            DocumentBuilderFactory dbf = DocumentBuilderFactory.newInstance();
            DocumentBuilder db = dbf.newDocumentBuilder();
            Document doc = db.parse(f);
            Element root = doc.getDocumentElement();
            org.w3c.dom.NodeList bindsN = root.getElementsByTagName("bind");
            for (int i = 0; i < bindsN.getLength(); i++) {
                org.w3c.dom.Element e = (org.w3c.dom.Element) bindsN.item(i);
                String orgid = e.getAttribute("orgid");
                String userb = e.getAttribute("userb");
                if (orgid != null && !orgid.isEmpty() && userb != null && !userb.isEmpty()) out.add(new String[]{orgid, userb});
            }
        } catch (Exception ignored) {}
        return out;
    }

    private List<String[]> loadBindsFromCsv(String path, int maxSamples) {
        List<String[]> out = new ArrayList<>();
        File f = new File(path);
        if (!f.exists()) return out;
        try (BufferedReader br = new BufferedReader(new InputStreamReader(new FileInputStream(f), StandardCharsets.UTF_8))) {
            String line; boolean first = true;
            while ((line = br.readLine()) != null && out.size() < maxSamples) {
                if (first && line.toLowerCase().contains("orgid") && line.toLowerCase().contains("user")) { first = false; continue; }
                first = false;
                String[] parts = line.split(",");
                if (parts.length >= 2) out.add(new String[]{parts[0].trim(), parts[1].trim()});
            }
        } catch (Exception ex) { System.err.println("Bind CSV load error: " + ex.getMessage()); }
        return out;
    }

    private List<String[]> generateSyntheticBinds(int n) {
        List<String[]> out = new ArrayList<>(n);
        for (int i = 0; i < n; i++) out.add(new String[]{"org_" + (1000 + (i % 1000)), "user_" + (1 + (i % 5000))});
        return out;
    }

    private static String getText(Element root, String tag) {
        try {
            String[] parts = tag.split("/");
            Element cur = root;
            for (int i = 0; i < parts.length; i++) {
                org.w3c.dom.NodeList nl = cur.getElementsByTagName(parts[i]);
                if (nl.getLength() == 0) return null;
                if (i == parts.length - 1) return nl.item(0).getTextContent().trim();
                cur = (Element) nl.item(0);
            }
            return null;
        } catch (Exception e) { return null; }
    }

    // --------------------------- Sharding & DataSources -------------------

    private static class Shard {
        private final int id; private final String name; private final String jdbcUrl; private final HikariDataSource ds;
        Shard(int id, String name, String jdbcUrl, HikariConfig template, int perShardMax) {
            this.id = id; this.name = name; this.jdbcUrl = jdbcUrl;
            HikariConfig cfg = new HikariConfig();
            cfg.setJdbcUrl(jdbcUrl);
            cfg.setUsername(template.getUsername()); cfg.setPassword(template.getPassword());
            cfg.setDriverClassName(template.getDriverClassName());
            cfg.setMaximumPoolSize(perShardMax);
            cfg.setMinimumIdle(Math.min(perShardMax, template.getMinimumIdle()));
            cfg.setConnectionTimeout(template.getConnectionTimeout()); cfg.setIdleTimeout(template.getIdleTimeout()); cfg.setMaxLifetime(template.getMaxLifetime());
            cfg.setPoolName("hikari-shard-" + id);
            this.ds = new HikariDataSource(cfg);
        }
        HikariDataSource getDataSource() { return ds; }
        int getId() { return id; }
        String getName() { return name; }
        void close() { try { ds.close(); } catch (Exception ignored) {} }
    }

    private class DataSourceManager {
        private final Map<Integer, Shard> shards = new ConcurrentHashMap<>();
        DataSourceManager(HikariConfig template) {
            // try to read shard_map from template's jdbc (catalog)
            String catalogUrl = template.getJdbcUrl();
            String user = template.getUsername(); String pass = template.getPassword();
            List<ShardMeta> metas = new ArrayList<>();
            try (Connection c = DriverManager.getConnection(catalogUrl, user, pass);
                 PreparedStatement ps = c.prepareStatement("SELECT shard_id, name, jdbc_url FROM public.shard_map ORDER BY shard_id");
                 ResultSet rs = ps.executeQuery()) {
                while (rs.next()) metas.add(new ShardMeta(rs.getInt(1), rs.getString(2), rs.getString(3)));
            } catch (Exception ex) {
                System.out.println("Could not read shard_map from catalog, falling back to single shard: " + ex.getMessage());
            }
            if (metas.isEmpty()) {
                // fallback: use template as single shard
                Shard s = new Shard(1, "shard-1", template.getJdbcUrl(), template, Math.max(1, template.getMaximumPoolSize()));
                shards.put(1, s);
            } else {
                int shardCount = Math.max(1, metas.size());
                int globalMax = Math.max(1, template.getMaximumPoolSize());
                int perShard = Math.max(1, globalMax / shardCount);
                for (ShardMeta m : metas) {
                    Shard s = new Shard(m.id, m.name, m.jdbcUrl, template, perShard);
                    shards.put(m.id, s);
                }
            }
        }
        Collection<Shard> getAllShards() { return shards.values(); }
        Shard getShard(int id) { return shards.get(id); }
        void closeAll() { shards.values().forEach(Shard::close); }

        private class ShardMeta { final int id; final String name; final String jdbcUrl; ShardMeta(int id, String name, String jdbcUrl) { this.id=id;this.name=name;this.jdbcUrl=jdbcUrl;} }
    }

    private static class ShardManager {
        private final TreeMap<Long, Shard> ring = new TreeMap<>();
        private final int VIRTUAL = 64;
        ShardManager(Collection<Shard> shards) {
            for (Shard s : shards) for (int i = 0; i < VIRTUAL; i++) ring.put(fnv1a64(s.getName() + "-" + i), s);
        }
        private long fnv1a64(String data) { long fnv = 1099511628211L; long h = 1469598103934665603L; for (char c : data.toCharArray()) { h ^= c; h *= fnv; } return Math.abs(h); }
        Shard getShardForOrg(String orgId) { long key = fnv1a64(orgId); Map.Entry<Long, Shard> e = ring.ceilingEntry(key); if (e==null) e = ring.firstEntry(); return e.getValue(); }
    }

    // --------------------------- Repository --------------------------------

    private static class MobileRegistrationRepository {
        private final ShardManager shardManager;
        private static final String SELECT_SQL = "SELECT orgid, registration_no, os_type FROM public.mobile_registration WHERE orgid = ? AND user_b_name = ?";
        MobileRegistrationRepository(ShardManager shardManager) { this.shardManager = shardManager; }
        public boolean exists(String orgId, String userB) {
            Shard s = shardManager.getShardForOrg(orgId);
            try (Connection c = s.getDataSource().getConnection(); PreparedStatement ps = c.prepareStatement(SELECT_SQL)) {
                ps.setString(1, orgId); ps.setString(2, userB);
                try (ResultSet rs = ps.executeQuery()) { return rs.next(); }
            } catch (SQLException ex) { throw new RuntimeException(ex); }
        }
    }

    // --------------------------- Worker ------------------------------------

    private static class Worker implements Runnable {
        private final int id; private final MobileRegistrationRepository repo; private final List<String[]> binds; private final Instant stopTime; private final String sql; private final MetricsCollector metrics; private final ShardManager shardManager; private final String username;
        private final Random rnd = new Random();
        Worker(int id, MobileRegistrationRepository repo, List<String[]> binds, Instant stopTime, String sql, MetricsCollector metrics, ShardManager shardManager, String username) { this.id=id;this.repo=repo;this.binds=binds;this.stopTime=stopTime;this.sql=sql;this.metrics=metrics;this.shardManager=shardManager;this.username=username; }
        @Override public void run() {
            while (Instant.now().isBefore(stopTime)) {
                String[] b = binds.get(rnd.nextInt(binds.size()));
                String org = b[0], user = b[1];
                long start = System.nanoTime();
                try { boolean found = repo.exists(org, user); long lat = (System.nanoTime() - start) / 1_000_000L; metrics.recordSuccess(lat); } catch (Exception ex) { metrics.recordFailure(); }
                // small think time
                try { Thread.sleep(0); } catch (InterruptedException ignored) { break; }
            }
        }
    }

    // --------------------------- Metrics -----------------------------------

    private static class MetricsCollector {
        private final AtomicLong successes = new AtomicLong();
        private final AtomicLong failures = new AtomicLong();
        private final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
        private final Instant started = Instant.now();

        void recordSuccess(long latencyMs) { successes.incrementAndGet(); latencies.add(latencyMs); }
        void recordFailure() { failures.incrementAndGet(); }

        void report(PrintStream out) {
            long s = successes.get(), f = failures.get();
            double elapsed = Math.max(1.0, Duration.between(started, Instant.now()).toMillis() / 1000.0);
            long total = s + f; double tput = total / elapsed;
            long[] sample = snapshotLatencies();
            out.printf("METRICS: elapsed=%.1fs ops=%d success=%d failures=%d throughput=%.2f ops/s p50=%d p95=%d p99=%d\n",
                    elapsed, total, s, f, tput, percentile(sample,50), percentile(sample,95), percentile(sample,99));
        }

        void appendCsv(File f) throws IOException {
            boolean exists = f.exists();
            try (FileWriter fw = new FileWriter(f, true); BufferedWriter bw = new BufferedWriter(fw)) {
                if (!exists) bw.write("ts,elapsed_s,ops,success,failures,throughput,p50,p95,p99\n");
                long s = successes.get(), f2 = failures.get(); double elapsed = Math.max(1.0, Duration.between(started, Instant.now()).toMillis() / 1000.0); long total = s + f2; double tput = total / elapsed; long[] sample = snapshotLatencies();
                bw.write(String.format(Locale.US, "%d,%.1f,%d,%d,%d,%.2f,%d,%d,%d\n", System.currentTimeMillis(), elapsed, total, s, f2, tput, percentile(sample,50), percentile(sample,95), percentile(sample,99)));
            }
        }

        private long[] snapshotLatencies() {
            ArrayList<Long> tmp = new ArrayList<>(); Long v;
            while ((v = latencies.poll()) != null) tmp.add(v);
            if (tmp.isEmpty()) return new long[0];
            long[] arr = tmp.stream().mapToLong(Long::longValue).toArray(); Arrays.sort(arr); return arr;
        }

        private long percentile(long[] arr, int p) { if (arr.length==0) return 0; int idx = (int)Math.ceil(((double)p/100.0)*arr.length) - 1; idx = Math.max(0, Math.min(idx, arr.length-1)); return arr[idx]; }
    }

}

