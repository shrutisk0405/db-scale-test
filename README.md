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
