# spark-parallel-ledger-etl

[![build](https://github.com/alessandrobruni/spark-parallel-ledger-etl/actions/workflows/build.yml/badge.svg)](https://github.com/alessandrobruni/spark-parallel-ledger-etl/actions/workflows/build.yml)

A Spring Batch job that runs five independent accounting computations **in parallel on a single Apache Spark
session** and writes the results to SQL Server.

It is a portfolio project about **explicit Java concurrency around a data pipeline**: bounded parallelism,
fail-fast cancellation, a serial fallback policy, and benchmarks that anyone can reproduce.

**Bigtable variant:** [spark-bigtable-ledger-etl](https://github.com/alessandrobruni/spark-bigtable-ledger-etl) is
the same pipeline plus a Bigtable serving table, filled by a sixth computation and read by key (local emulator).

![Pipeline: source data, checks in order, five calculations in parallel on one SparkSession, every write through the write strategy chosen at startup (batched INSERTs, driver bulk copy or own parallel bulk copy), report and audit](docs/images/pipeline.svg)

> **Status: work in progress.** The job runs end to end, with unit tests and reproducible benchmarks.
> What comes next is in the [Roadmap](#roadmap).

## At a glance

FULL run on one laptop: 1.06 million journal lines, five computations, the million-row detail output included
(night of 5-6 December 2026: median of four runs per mode, after one warm-up run; details in
[Benchmarks](#benchmarks)).

<sub><i>warm-up -> the first run of each mode fills the SQL Server and OS caches; it is left out, so the medians compare runs on warm data.</i></sub>

| Mode                                        | Strategy             | Whole job  | vs serial with batched INSERTs |
|---------------------------------------------|----------------------|------------|--------------------------------|
| Batched INSERTs, serial                     | `jdbc-batch`         | 258 s      | 1.0x                           |
| Batched INSERTs, parallel (max 3)           | `jdbc-batch`         | 255 s      | 1.0x                           |
| Driver bulk copy, serial                    | `bulk-copy`          | 79 s       | 3.3x                           |
| Driver bulk copy, parallel (max 3)          | `bulk-copy`          | 66 s       | 3.9x                           |
| Own parallel bulk copy, serial              | `parallel-bulk-copy` | 38 s       | 6.8x                           |
| **Own parallel bulk copy, parallel (max 3)** | `parallel-bulk-copy` | **33 s**   | **7.9x**                       |

- **The write is the big lever.** The million-row detail output dominates the job. The bulk protocol writes it
  four to five times faster than batched INSERTs (about 238 s down to 52 s); the own bulk copy writer, with four
  connections loading a heap under a table lock, three to four times faster again (down to 14-18 s).
- **Parallelism pays only when there is something to overlap.** With batched INSERTs one 240-second write is
  about 90% of the job: running the four small computations next to it gains nothing. With bulk copy the same
  overlap saves about 15%.
- **Together: from 4 min 18 s to 33 s.** The write method is chosen in `application.yml` (Strategy pattern), the
  parallelism in `ledger.orchestration`, without changing code. Reading the sources (13-14 s) is now about 40%
  of the fastest job: the next thing to optimize.

## What it does

The source is an invented general ledger in SQL Server (schema `src`): legal entities, a chart of accounts,
daily exchange rates and millions of journal lines, generated deterministically.

The job produces five outputs (schema `out`):

| Output           | Content                                                      |
|------------------|--------------------------------------------------------------|
| Trial balance    | Debit and credit totals per entity, account and period       |
| Income statement | Monthly revenue and expenses per entity                      |
| Balance sheet    | Assets, liabilities and equity at the end of the period      |
| VAT summary      | Taxable amount and VAT per rate and period                   |
| Journal lines in EUR | Every journal line with its amount at the daily exchange rate: about 1 million rows, the detail-level output where the write method matters |

The five computations do not depend on each other, so they can run at the same time on a shared Spark session.
The interesting part is controlling that concurrency: how many run together, what happens when one fails,
and when running them one after another is actually faster.

## Architecture

![Architecture: a JVM with Spring Batch and Spark, and SQL Server in Docker, on one laptop](docs/images/architecture.svg)

- One `SparkSession` (local mode) shared by all computations.
- Sources are read once from SQL Server with a partitioned JDBC read and cached in Spark memory.
- Each computation is a Spark SQL query; results go through one of three write strategies, chosen in
  `application.yml` (see [Load modes](#load-modes)).
- Spring Batch metadata lives in SQL Server, in its own schema (`batch`).

## Concurrency design

![Concurrency: the same five calculations in series, in parallel with a limit of 3, and in a fail-fast run](docs/images/concurrency.svg)

- **Explicit parallelism.** `ParallelComputationRunner` starts one virtual thread per computation with
  `Executors.newThreadPerTaskExecutor`, in plain Java, instead of hiding the threads in a Spring Batch split.
- **Bounded, in plan order.** Only the job thread starts computations: up to
  `ledger.orchestration.max-concurrent` (default 3), then a new one each time one finishes. The limit protects
  SQL Server from too many concurrent writes.
- **Heaviest first.** Each computation declares a relative weight. In parallel the heaviest start first: the
  million-row journal output starts at once, and the light ones fill the free slots around it instead of a
  heavy one starting last.
- **Serial fallback.** `ExecutionPolicy` is plain, immutable Java: below a heap threshold, or when forced by
  configuration, the plan has a limit of 1 and the same code runs the computations one at a time, lightest first
  (early results, cheap failures).
- **Fail-fast.** Results are taken in completion order with an `ExecutorCompletionService`. At the first failure
  the running computations are cancelled (Spark jobs stopped by job tag, threads interrupted) and the pending
  ones are never started. The step fails and the job ends as `FAILED`. A Spring Batch split would wait for every
  flow to finish before reporting the failure.
- **No thread left behind.** The executor is closed with try-with-resources: `close()` waits for every thread,
  so nothing is still writing when the step reports its status.
- **Fair scheduling.** Each computation runs its Spark jobs in its own FAIR pool (`fairscheduler.xml`), so the
  cores are shared between the computations running at the same time, and cores freed by a finished one go to
  the others.
- **Stateless components.** Computations are singletons without mutable fields: everything a run needs comes in
  as a parameter, and results go back through the `Future`, never through shared fields.
- **Tested without Spark.** `ParallelComputationRunnerTest` checks the order, the limit, fail-fast and the serial
  plan with fake computations. Latches drive every step, so the tests take milliseconds and never depend on
  timing.

What happens when a computation fails:

```mermaid
sequenceDiagram
    participant J as Step 4 (job thread)
    participant JL as calc-1 journal-line-eur
    participant BS as calc-2 balance-sheet
    participant TB as calc-3 trial-balance
    participant IS as income-statement
    participant VAT as vat-summary
    Note over JL,TB: limit 3, heaviest first
    Note over IS,VAT: pending, not started
    TB-->>J: fails
    J->>JL: cancel Spark jobs by tag + interrupt
    J->>BS: cancel Spark jobs by tag + interrupt
    Note over IS,VAT: never started
    Note over J: close() waits for all threads, step FAILED
```

## Load modes

| Run | Output replaced | How |
|-----|-----------------|-----|
| `mode=FULL` | whole tables | `TRUNCATE`, then the write strategy (batched INSERTs, driver bulk copy or own parallel bulk copy) |
| `mode=UPDATE period=2025-11` | one month | staging table, then `DELETE` + `INSERT ... SELECT` in **one transaction** |
| `entity=IT01` (with either mode) | one company | same as UPDATE, filtered by entity |

- **UPDATE reads history up to the end of the month**, because the balance sheet is cumulative; the monthly
  outputs use only the lines of that month.
- **Slices are replaced atomically.** Spark writes the new rows to a staging table in parallel; then one
  transaction deletes the old slice and copies the new one in. Until the commit, readers see the old data, and a
  failure leaves the table as it was.
- **Writers.** Three write strategies, chosen with `ledger.io.write-method`: batched INSERTs over several
  connections (`jdbc-batch`), the driver's bulk copy over one connection (`bulk-copy`), and an own writer with
  the driver's `SQLServerBulkCopy` API, a table lock and several connections on a heap (`parallel-bulk-copy`,
  the default).

## Tech stack

| Component       | Version                     |
|-----------------|-----------------------------|
| Java            | 25 (Temurin 25.0.5)         |
| Spring Boot     | 4.1.3                       |
| Spring Batch    | 6.0                         |
| Apache Spark    | 4.2.1 (Scala 2.13, local mode) |
| SQL Server      | 2022 CU27, in Docker        |
| Build           | Maven 3.9.11 via Maven Wrapper |

## Getting started

Prerequisites: **JDK 25** (25.0.3 or later) and **Docker Desktop**. Maven is not needed: the wrapper downloads it.

```bash
cp .env.example .env          # Windows cmd: copy .env.example .env   - then change the passwords
docker compose up -d          # SQL Server + one-shot init: database, schemas, application login
./mvnw verify                 # build and unit tests, no database needed   - Windows cmd: mvnw.cmd verify
```

Then generate the source data once and run the job, as below.

### Generate the source data

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=generate        # Windows cmd: mvnw.cmd ...
```

The `generate` profile recreates the source tables and fills them with about 1 million journal lines, written
with the configured write strategy, then the application exits. For a larger dataset (about 10 million lines):

```bash
./mvnw spring-boot:run -Dspring-boot.run.profiles=generate -Dspring-boot.run.arguments=--ledger.generator.entries=4000000
```

The data is deterministic: the same seed always produces the same rows, whatever the number of cores.

### Run the job

```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="mode=FULL"                        # everything
./mvnw spring-boot:run -Dspring-boot.run.arguments="mode=UPDATE period=2025-11"       # one month
./mvnw spring-boot:run -Dspring-boot.run.arguments="mode=FULL entity=IT01"            # one company
```

| Parameter | Values | Rule |
|-----------|--------|------|
| `mode`    | `FULL`, `UPDATE` | required |
| `period`  | `yyyy-MM` | required with `UPDATE`, rejected with `FULL` |
| `entity`  | entity code, e.g. `IT01` | optional |

Invalid parameters stop the job before it starts, with a message that says what is wrong.
The process exit code is 0 when the job completes, 1 otherwise.

Settings can be changed for one run with `--` arguments, for example to compare serial and parallel:

```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="mode=FULL --ledger.orchestration.force-serial=true"
```

**Running from an IDE:** copy the JVM options listed in the `spark.jvm.args` property of `pom.xml` into the run
configuration. Spark needs them to access JDK internals on Java 17 and later.

**Resetting the database:** `docker compose down -v` removes the container and its data volume. This is also
needed after changing the passwords in `.env`, because SQL Server stores them on first start.

## Configuration

Local settings live in `.env` (git-ignored), read by both Docker Compose and Spring Boot.

| Variable                    | Purpose                                              |
|-----------------------------|------------------------------------------------------|
| `MSSQL_SA_PASSWORD`         | SQL Server administrator password                    |
| `APP_DB_PASSWORD`           | Password of the application login `ledger_app`       |
| `SQLSERVER_IMAGE_TAG`       | SQL Server image tag, pinned (default `2022-CU27-GDR2-ubuntu-22.04`) |
| `SQLSERVER_CPUS`            | CPU limit of the SQL Server container                |
| `SQLSERVER_MEM_LIMIT`       | Memory limit of the SQL Server container             |
| `SQLSERVER_MEMORY_LIMIT_MB` | SQL Server's own memory cap, below the container limit |

Main application settings (`ledger-app/src/main/resources/application.yml`):

| Property                                  | Default    | Purpose                                         |
|-------------------------------------------|------------|-------------------------------------------------|
| `ledger.orchestration.max-concurrent`     | 3          | computations running at the same time           |
| `ledger.orchestration.serial-below-heap-mb` | 2048     | below this JVM heap, run one at a time          |
| `ledger.orchestration.force-serial`       | false      | always one at a time (benchmarks)               |
| `ledger.io.read-partitions`               | 6          | parallel JDBC reads of the journal lines        |
| `ledger.io.write-method`                  | parallel-bulk-copy | how rows are written: `jdbc-batch`, `bulk-copy` or `parallel-bulk-copy` |
| `ledger.io.write-partitions`              | 4          | max connections per table (`jdbc-batch`, `parallel-bulk-copy`) |
| `ledger.io.fetch-size`                    | 10000      | rows per round trip when reading                |
| `ledger.io.batch-size`                    | 10000      | rows per batch when writing                     |
| `ledger.spark.master`                     | local[6]   | Spark worker threads                            |

## Project structure

Four Maven modules. The dependency direction is the point: **the batch module has no Spark dependency**.
It runs computations through the `LedgerComputation` interface; the Spark implementations live in the etl
module, and the app module wires them together. So the concurrency logic can be unit-tested with fake
computations, without starting Spark, and Maven rejects any accidental import across the boundary.

```text
ledger-app ──► ledger-batch ──► ledger-api
     └───────► ledger-etl ────► ledger-api
```

```text
.
├── pom.xml                         parent: versions, Spark JVM options, module list
├── ledger-api                      contract, plain Java: LedgerComputation, RunResources, RunScope, log markers
├── ledger-etl                      Spark: SparkSession, generator, source cache, 5 computations (+ SQL), write strategies
├── ledger-batch                    Spring Batch: job, checks, parallel runner and policy, audit (+ output schema)
├── ledger-app                      entry point, application.yml, profiles, executable jar
├── docker-compose.yml              SQL Server + init container
├── docker/sqlserver/init.sql       database, schemas, application login
├── scripts                         benchmark: run script (cmd and sh) and SQL report
└── docs/images                     README diagrams: SVG + Excalidraw source (open on excalidraw.com)
```

## Benchmarks

**Method**

- Same machine and the same seeded data for every run; versions and hardware listed below.
- Timings read from the database, not from the console: step times from the Spring Batch job repository,
  computation times from `out.job_audit`, write times from `out.write_audit`.
- Modes alternate run by run, so a laptop that gets warmer slows all of them, not just the last one.
- By default five runs per mode, the first one discarded as a warm-up (SQL Server and OS caches still cold);
  median, minimum and maximum reported.

**Run it**

```bash
scripts\benchmark.cmd [runs]       # Windows cmd: six modes alternating, 5 runs per mode by default
bash scripts/benchmark.sh [runs]   # Linux, macOS, Git Bash
```

The script runs the FULL job in six modes: parallel or serial (`--ledger.orchestration.force-serial`), each
with `--ledger.io.write-method=jdbc-batch`, `bulk-copy` and `parallel-bulk-copy`. It tags each run with job parameters (`bench`,
`bench.session`), then prints a report from `scripts/benchmark-report.sql`: `calc_s` is the wall time of the
computations, `step_s` adds reading and caching the sources, `job_s` is the whole job. Run logs go to
`target/benchmark/`.

**Hardware:** Dell XPS 15 7590, Intel i7-9750H (6 cores, 12 threads), 32 GB RAM, SSD, Windows 11, on AC power.
Spark and SQL Server share the same machine; the SQL Server container is limited to 4 CPUs and 6 GB.

**Results: six modes** (night of 5-6 December 2026, FULL mode, 1.06 million journal lines, five computations,
`local[6]`; five runs per mode, alternating, the first one left out as a warm-up; medians of the four measured
runs, with their range for the detail write; session `20261205-224530`)

| Mode                           | Journal lines EUR (1M rows)        | Other four computations    | Step incl. reading the sources | Whole job |
|--------------------------------|------------------------------------|----------------------------|--------------------------------|-----------|
| `jdbc-batch`, serial           | 236.1 s (235.6-251.3)              | 8.4 s, one after another   | 257.3 s                        | 258.4 s   |
| `jdbc-batch`, parallel         | 240.4 s (238.4-251.3)              | 4.1-9.7 s each, alongside  | 253.8 s                        | 254.8 s   |
| `bulk-copy`, serial            | 53.5 s (45.2-64.7)                 | 9.9 s, one after another   | 77.8 s                         | 78.8 s    |
| `bulk-copy`, parallel          | 51.5 s (49.1-73.3)                 | 2.0-6.4 s each, alongside  | 65.0 s                         | 66.0 s    |
| `parallel-bulk-copy`, serial   | 14.0 s (13.0-15.1), 4 connections  | 8.8 s, one after another   | 36.8 s                         | 38.0 s    |
| `parallel-bulk-copy`, parallel | 17.8 s (16.9-19.1), 4 connections  | 3.3-9.9 s each, alongside  | 31.5 s                         | 32.6 s    |

What the numbers say:

- **Bulk copy cuts the job by 70-75%** (258 s to 79 s in series, 255 s to 66 s in parallel), because the
  detail write is most of the job. **The own parallel bulk copy halves it again** (38 s and 33 s): the detail
  write drops to 14 s in series, where it has the cores and SQL Server to itself, and to 18 s in parallel,
  where it shares them with the small computations.
- **With batched INSERTs, parallel gains nothing** (1%, within the spread between runs). The part that can
  overlap, the four small computations, is a few percent of the job (Amdahl's law), and the big write gets a
  little slower when it shares the cores and SQL Server with them.
- **With bulk copy, parallel saves 14-16%** (78.8 s to 66.0 s, 38.0 s to 32.6 s): the small computations are a
  bigger share of the computation time, and running them next to the write hides them.
- **Reading and caching the sources (13-14 s) is now about 40% of the fastest job**: the next thing to optimize.
- **The laptop got warmer during the night**: the last round was the slowest for almost every mode (the driver's
  bulk copy up to 90 s for the whole job), which is why the modes alternate and medians are reported. The own
  writer was the most stable: 16.9-19.1 s for the detail write in parallel.
- A first round with one run per mode (session `20261205-212119`) gave the same picture: 276, 278, 75, 68, 35
  and 32 s.

**Write methods, table by table** (`SELECT * FROM out.write_comparison`, FULL writes)

| Table                          | Rows      | `jdbc-batch`, 4 connections | `bulk-copy`, 1 connection | `parallel-bulk-copy`, 4 connections |
|--------------------------------|-----------|-----------------------------|---------------------------|-------------------------------------|
| `out.journal_line_eur` (job)   | 1,059,669 | 250.8 s · 4,225 rows/s      | 49.4 s · 21,451 rows/s (5.1x) | **19.0 s · 55,772 rows/s (13.2x)** |
| `src.journal_line` (generator) | 1,059,669 | 248 s · 4,272 rows/s        | 47.4 s · 22,333 rows/s (5.2x) | - (table with indexes: one connection) |
| Small tables (8 to 3,650 rows) | -         | 0.3 to 7.2 s                | 0.4 to 6.2 s              | 1.1 to 9.7 s                        |

Medians of the writes recorded on 5 December; speedups against `jdbc-batch`.

- **On a million rows the protocol matters more than the number of connections.** One bulk copy connection is
  five times faster than four connections sending batched INSERTs, with the same result on two different tables.
- **Then the connections matter, if the table allows them.** With the own bulk copy writer, four connections
  load the heap at the same time under a table lock: 2.6 times faster than the driver's bulk copy and 13 times
  faster than batched INSERTs. The extra code (three small classes) pays for itself on large tables.
- **On small tables there is no real difference.** Fixed costs dominate (connection, table metadata, starting a
  Spark job); the own writer even pays a little more, because it opens new connections and checks the indexes
  before every write. The measured time also includes the computation itself, because Spark is lazy and the write is
  the action that runs the query: on the small outputs it is mostly computation, on the detail output (a join on
  cached data) almost all writing.
- **The driver's bulk copy with four connections fails** with error 4891 (see [Design notes](#design-notes)), so
  `bulk-copy` uses one connection per table, and `parallel-bulk-copy` gives several connections only to heaps.

### Lessons from the logs

- **One connection instead of four.** The first JDBC run of the detail output took 753 s. The log showed a
  single task for the whole write (`Finished task 0.0 in stage 19.0 ... (1/1)`). Spark had broadcast the wrong
  side of the join: the cache of the exchange rates was not filled yet, so its size was unknown and taken as very
  large, while the filled cache of the journal lines looked small. Spark copied the million lines to every task
  and streamed the rates table, which has a single partition, so the result had a single partition too. The fix:
  fill every cache before the computations start, and a `BROADCAST(f)` hint in the query. 753 s became 248 s.
- **Four connections, three times faster, not four.** The journal lines are read in six partitions and the write
  packs them into four; `coalesce` cannot split a partition, so two writers get a third of the rows each and two
  a sixth. The log confirms it: two write tasks took about 134 s, the other two about 261 s. The slowest writers
  carry a third of the rows, so 3x is the ceiling, and 3.0x is what was measured.
  Read partitions should be a multiple of write partitions; that is the next experiment.
- **The audit records the configuration, not what happened.** `writers` in `out.write_audit` is the configured
  maximum: the run with a single connection still recorded 4. The real number is the task count in the Spark log.

**Earlier result, before the detail output:** with only the four aggregate computations and batched INSERTs,
parallel saved about 23% on the computations and 10% on the whole step (session `20261205-193946`, four runs
per mode). Each Spark query already uses all six cores, so queries running at the same time mostly share them.

**Next scenarios:** 10 million lines, `local[2]` and `local[4]`, read and write partitions in a multiple ratio,
faster reading of the sources, indexes created before vs after loading, FULL vs UPDATE.

## Design notes

- **Log4j2 instead of Logback.** Spark is built on Log4j2; using Logback as well would put two SLF4J bindings on
  the classpath.
- **Jackson 2 pinned to Spark's version.** Spring Boot 4 uses Jackson 3 (`tools.jackson`) for itself, Spark still
  uses Jackson 2. They live in different packages, but Jackson 2 must match the version Spark was built with.
- **`--add-opens` JVM options.** Spark accesses JDK internals that are closed by default since Java 17.
- **No foreign keys on source tables.** They would slow down bulk loading of millions of rows; integrity is checked
  by the job's verification steps instead.
- **Batch metadata in its own schema, created with READ COMMITTED.** Keeps framework tables apart from data and
  avoids deadlocks on the metadata tables when job executions are created concurrently on SQL Server.
- **Four modules, one rule.** `ledger-api` is the contract between the batch and the Spark side and stays small:
  only what both need. Library modules depend on plain Spring jars, not starters, so logging and
  auto-configuration are chosen in one place, the app module.
- **One shared `SparkSession`.** Created once as a Spring bean and stopped on shutdown. Spark accepts jobs from
  several threads at the same time, which is what the parallel step relies on.
- **Spark web UI disabled.** Nobody watches a batch job while it runs; turning the UI off saves memory and
  threads and avoids opening port 4040 (on Windows, the development OS, that triggers a firewall prompt).
  Set `ledger.spark.ui-enabled=true` to inspect a run locally.
- **Adaptive Query Execution, tuned only where it matters.** AQE is on by default in Spark 4.2. The configuration
  changes just four settings: larger target partitions (128 MB), a 32 MB minimum, `parallelismFirst=false` so
  that the 128 MB is the target rather than only an upper limit (several computations share the cores, so fewer
  and larger tasks are preferred), and a 64 MB broadcast threshold for the small lookup tables. Settings equal to Spark's defaults are not repeated.
- **Deterministic generator in Spark SQL.** Every value is a hash of (seed, entry id, salt) instead of a random
  number, so the dataset does not change with the number of partitions. Each journal entry is expanded into
  lines by joining it with a small table of posting rules, so every entry balances by construction.
- **Verification in SQL Server.** The source checks (balanced entries, exchange rates, known accounts) are SQL
  queries that run where the data is; only the counts travel to the application. Period and entity filters use
  bind parameters, never concatenated values.
- **Own job launcher instead of Spring Boot's default runner.** In Spring Batch 6, when a job defines an
  incrementer, the parameters given at launch are ignored and only the next instance is started. The job has
  no incrementer; `LedgerJobRunner` turns the command line arguments into job parameters and adds a unique
  `run.at`, so every launch is a new instance (writes are idempotent, reruns are safe). It also maps the job
  status to the process exit code.
- **Tasklets without a transaction manager.** Spring Batch 6 makes the transaction manager optional for tasklet
  steps. The job uses that: no database transaction stays open around work that can take minutes.
- **Three write strategies, chosen in `application.yml`.** `ledger.io.write-method` picks how rows reach SQL
  Server, for the generator and the job outputs alike (Strategy pattern): `JdbcBatchWrite` sends batched INSERTs
  over several connections, `DriverBulkCopyWrite` turns on the driver's bulk copy (`useBulkCopyForBatchInsert`)
  with one connection per table, `ParallelBulkCopyWrite` is an own bulk copy writer (below). `TableWriter`
  picks the strategy at startup and fails at once if none matches. The strategies are grouped by mechanism, in
  the packages `io.write.jdbc` (Spark's JDBC writer) and `io.write.bulkcopy`; the third strategy was one new
  class plus two helpers, and nothing else changed.
- **Why bulk copy uses one connection per table.** With four writers on the same table, the driver's bulk copy
  failed with error 4891 ("Insert bulk failed due to a schema change"): a bulk insert cannot be recompiled, and
  parallel loads into a freshly created table with indexes change its statistics. One writer is still about 5
  times faster than four batched-INSERT writers. Parallel bulk loads need heap tables without indexes and a table
  lock, with the indexes built afterwards: that is what the third strategy does.
- **Own bulk copy writer (`parallel-bulk-copy`).** Each Spark partition (`foreachPartition`) opens its own
  connection and transaction and writes with the driver's `SQLServerBulkCopy` API: table lock (`TABLOCK`),
  batches of `batch-size` rows, NULLs kept, columns mapped by name. On a heap the bulk update locks of different
  connections are compatible, so the partitions load at the same time, and with the simple recovery model the
  load is minimally logged. Before writing, the strategy checks `sys.indexes`: a table with indexes (the source
  tables) gets one connection, the rule learned from error 4891. `RowBulkData` adapts Spark rows to the
  driver's bulk source (types from the Spark schema), and Spark accumulators count the connections actually
  used, which the log reports. The connection settings travel with the Spark task: fine in local mode, a secret
  store on the executors in a cluster.
- **Row counts from the database.** After a load, rows are counted with `COUNT_BIG(*)` in SQL Server instead of
  `Dataset.count()`, which would compute the whole dataset a second time.
- **Virtual threads.** The computation threads spend almost all their time waiting for Spark and SQL Server,
  which is what virtual threads are made for. Since Java 24 (JEP 491) a virtual thread no longer pins its carrier
  thread inside `synchronized`, which Spark uses in many places. The limit on parallelism is set by the job
  thread, not by the number of threads.
- **No semaphore, on purpose.** The first version started all the virtual threads at once and limited them
  with a `Semaphore` acquired inside each thread. A test run showed the VAT summary, last in the plan, taking a
  permit before the income statement: the threads race to reach `acquire()`, and a fair semaphore would not help,
  because fairness only orders threads that are already waiting. Now the job thread starts the computations
  itself, one by one in plan order, so the order is guaranteed, no thread sits waiting for a permit, and after a
  failure the pending computations are simply never started. A semaphore stays the right tool when many
  threads submit work on their own.
- **Structured concurrency not used yet.** `StructuredTaskScope` expresses "run these, cancel the rest at the
  first failure" directly, but in Java 25 it is still a preview API. The runner uses stable APIs only; moving to
  it will be a small change once it is final.
- **Cancellation by job tag.** Interrupting a thread does not stop the Spark jobs it started: they keep running
  on Spark's own threads. Each computation tags its jobs (`ledger-<name>`) and `cancel()` calls
  `cancelJobsWithTag`, so exactly that computation's jobs stop.
- **Read once, compute five times.** The source tables are read once, cached in Spark memory and materialized
  with `count()` in the job thread before the computations start. The computations read from memory, and SQL
  Server serves one read instead of five. Filling every cache up front also gives the optimizer the real table
  sizes (see [lessons from the logs](#lessons-from-the-logs)). The cache is released in a `finally` block, also
  when a computation fails.
- **Audit written by the job thread.** Each result goes to `out.job_audit` as soon as its computation finishes,
  from the completion loop in the job thread, not from the workers. The report step reads the audit back, so
  the numbers it prints come from the database.

## Roadmap

- [x] Project skeleton: Maven Wrapper, Spring Boot 4.1, Spark 4.2 dependencies, SQL Server in Docker
- [x] Source schema
- [x] `SparkSession` bean and typed configuration
- [x] Deterministic data generator
- [x] Job: parameter validation, schema and quality checks
- [x] Parallel orchestration step: bounded, fail-fast, serial fallback
- [x] FULL and UPDATE modes
- [x] Unit tests for the runner and the policy, with fake computations (no Spark)
- [x] Write strategies chosen in `application.yml`: batched INSERTs or the driver's bulk copy
- [x] Third write strategy, own SQL Server bulk copy writer: table lock, parallel loads on heap tables
- [x] Detail-level output (1 million rows), to compare the write methods on real volume
- [x] Benchmarks: serial vs parallel with the three write strategies, five runs per mode
- [x] CI with GitHub Actions: build and tests on every push
- [ ] Integration tests: Testcontainers, fault injection
- [ ] Generator: source tables loaded as heaps, primary keys and indexes built afterwards
- [ ] Benchmarks: 10 million lines, fewer cores, faster reading of the sources
- [ ] Observability: JSON logs, metrics and traces with OpenTelemetry (one span per computation, to see them overlap)

## License

[MIT](LICENSE). This is a personal project, written from scratch on personal time and hardware, with a synthetic dataset.
