DB Scale Workload Generator

This project is a small Java workload generator that simulates multi-threaded SQL SELECT traffic against a PostgreSQL database using HikariCP connection pooling.

Features
- Configurable HikariCP settings in `src/main/resources/hikari-config.xml`
- Multi-threaded worker pool with copies, ramp-up, and total duration
- PreparedStatement with bind variables
- Simple runtime metrics (successes, failures, avg latency)

How to build
1. Install JDK 11+ and Maven.
2. From the project root run:

```powershell
mvn clean package -DskipTests
```

Run
```powershell
java -jar target/db-scale-workload-1.0.0-jar-with-dependencies.jar
```

Notes
- Replace credentials in `src/main/resources/hikari-config.xml` before running.
- To push to GitHub locally:

```powershell
cd "c:\Users\shrut\OneDrive\Desktop\db scale\db-scale-workload"
git init
git add .
git commit -m "Initial commit: workload generator"
# create remote on GitHub and then:
git remote add origin <your-remote-url>
git branch -M main
git push -u origin main
```

Detailed workflow and developer notes
-----------------------------------

This project implements an application-level workload generator with sharding and per-shard connection pools.

High-level components
- `hikari-config.xml` — HikariCP template (jdbcUrl, username, password, maximumPoolSize).
- `workload-config.xml` — workload parameters (copies, rampUpSeconds, totalDurationSeconds, SQL override, prepopulate settings, optional `<bind>` entries).
- `WorkloadGenerator.java` — single-file implementation that:
	- loads configs, builds per-shard Hikari pools (reads `public.shard_map` from the catalog DB if present),
	- loads bind-pairs (CSV, workload XML, or synthetic generator),
	- optionally prepopulates shards with synthetic rows,
	- schedules worker threads (copies, ramp-up), routes queries to the right shard, and collects metrics,
	- reports metrics to console and appends time-series rows to `metrics.csv`.

Runtime sequence (short)
1. Load Hikari template from `hikari-config.xml`.
2. Load workload settings from `workload-config.xml`.
3. Load or generate bind pairs used as PreparedStatement parameters.
4. Build per-shard Hikari pools by reading `public.shard_map` from the catalog DB. If `shard_map` is absent, falls back to a single shard using the template JDBC URL.
5. Optionally prepopulate each shard with synthetic rows (controlled by `prepopulate` in the workload config).
6. Start worker threads (totalWorkers = `maxConnections`, ramped up over `rampUpSeconds`) that execute the specified SELECT with bind variables.
7. Periodic reporter writes aggregate metrics to the console and appends CSV rows to `metrics.csv`.

Metrics recorded
- Total operations (ops = success + failures)
- Successes and failures
- Throughput (ops/sec)
- Approximate p50, p95, p99 latencies (lightweight sampling)
- CSV export file: `metrics.csv` (timestamped time-series you can import into spreadsheets)

Quick smoke test (safe local run)
1. Edit `src/main/resources/hikari-config.xml` and set safe local credentials, set `maximumPoolSize` to 10.
2. Edit `src/main/resources/workload-config.xml` to use small values:
	 - `maxConnections`: 10
	 - `copies`: 2
	 - `rampUpSeconds`: 5
	 - `totalDurationSeconds`: 30
	 - `prepopulate/enabled`: false
3. Build and run:
```powershell
cd "c:\Users\shrut\OneDrive\Desktop\db scale\db-scale-workload"
mvn clean package -DskipTests
java -jar target/db-scale-workload-1.0.0-jar-with-dependencies.jar src/main/resources/hikari-config.xml src/main/resources/workload-config.xml
```

Notes & safety
- The runner can execute DDL and INSERT statements when prepopulate is enabled — do NOT run prepopulate against production databases.
- Percentile calculations are approximate and sample-based; switch to HDRHistogram for high-fidelity p99 under load.
- If your environment uses multiple shards, verify `public.shard_map` entries are correct and reachable from the catalog JDBC URL.

Want me to push this repository to GitHub for you?
- I can push if you provide the remote URL, or run the following locally:
```powershell
cd "c:\Users\shrut\OneDrive\Desktop\db scale\db-scale-workload"
git add README.md
git commit -m "docs: add workflow, metrics, and smoke-test instructions"
git push
```
