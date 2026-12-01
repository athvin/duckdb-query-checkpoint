# Resuming a running DuckDB query

This fork of DuckDB v2.0.1 can pause a Parquet or DuckLake aggregation when a pod receives `SIGTERM`. By default the worker runs until shutdown or successful completion. Shutdown saves the partial groups and next input position on the job volume. A replacement resumes from that position. A successful query returns its SQL result without creating a final checkpoint.

DuckDB’s SQL `CHECKPOINT` folds committed changes from the WAL into the database file. This fork also saves the in-flight query’s partial aggregates and input cursor to the job volume. A replacement worker can open that job and continue the aggregation.

The single-file input takes two nullable physical `BIGINT` columns and one thread.

```sql
SELECT k, count(*), sum(v) FROM read_parquet(?) GROUP BY k
```

A pre-optimizer callback validates the bound query and replaces its input scan on the checkpoint-enabled connection. DuckDB optimizes and executes the original grouped `count(*)` and `sum(v)`. The scan forwards data chunks and checks for checkpoint requests at completed row groups. When a save is due, the scan ends the current SQL statement at the recorded cursor. DuckDB returns one partial result per key. The worker combines these rows with previously saved groups and commits the combined result and cursor together. A continuing worker starts the next statement at that cursor. With the default settings and no interruption, one native aggregate scans the entire input and returns its result directly. If the worker restored earlier groups, it merges them with the remaining groups to produce the output. Unsupported query shapes raise an error.

## Build and run

Use a C++ toolchain, CMake, Ninja, SQLite development headers and Python 3.11 or newer on Linux or macOS. Run the commands from the repository root. The native worker links DuckDB and Parquet from this checkout. If the system Python is older, substitute `uv run --no-project --python 3.12 python` for `python3` in the examples.

```sh
cmake -S . -B build/resume -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DDUCKDB_EXPLICIT_VERSION=v2.0.1 -DBUILD_QUERY_CHECKPOINT=ON -DBUILD_UNITTESTS=OFF \
  "-DSTATICALLY_LINK_EXTENSIONS=core_functions parquet"
cmake --build build/resume --target query_checkpoint shell -j4

build/resume/duckdb -c "COPY (SELECT i%127 AS k, i AS v FROM range(4000000) t(i))
  TO '/tmp/checkpoint-input.parquet' (FORMAT parquet, ROW_GROUP_SIZE 4096)"
python3 tools/query_checkpoint/checkpoint.py start /tmp/example-job /tmp/checkpoint-input.parquet
```

The job directory is the durable job ID. `start` takes a previously unused directory name, ingests a read-only SHA-256-named input copy and creates generation zero. It publishes the job directory with a rename. A crash during ingestion allows a fresh `start` with the original input. Once the directory is published, use `resume`. Workers write typed tab-separated query results to stdout. With a different build directory, set `CHECKPOINT_WORKER` to the absolute worker executable.

Run the following from another terminal while the worker is active. The commands open the job's SQLite file independently of the worker.

```sh
python3 tools/query_checkpoint/checkpoint.py status /tmp/example-job
python3 tools/query_checkpoint/checkpoint.py checkpoint /tmp/example-job --pause
python3 tools/query_checkpoint/checkpoint.py resume /tmp/example-job
```

`--every 0` is the default. During execution, either `SIGTERM` or `checkpoint --pause` saves at a row-group boundary and exits. A plain `checkpoint` request to continue scanning requires an explicitly enabled periodic interval. Set `--every N` to a positive number to opt into periodic saves. A timed-out pause request stays queued. If completion wins a race with a pause request, the caller can observe the completed status. A hard kill can recover only from a checkpoint that finished before the kill.

On success, the worker flushes the SQL output and records a small completion receipt. The last saved generation, cursor and aggregate payload stay untouched. `status` reports that durable cursor separately from `completed_cursor`, the end of the finished query. Standalone commands send output to stdout. Running them again reads from the last checkpoint, or from the beginning if there was none. The managed runner publishes and reuses `result.tsv`. If a shutdown interrupts output already being streamed, the worker saves the finished groups and exits with retry code 75. Consumers must discard the incomplete stream.

## Run on DuckLake

The same worker can run `SELECT k, count(*), sum(v) FROM lake.schema_name.table_name GROUP BY k` directly against a DuckLake table. The integration has been tested with a local DuckDB-backed DuckLake 1.1 metadata catalog and DuckLake extension revision `08089b16dc` on DuckDB 2.0.1. The grouping key `k` and the measure `v` must both have SQL type `BIGINT`. The Docker image includes the signed DuckLake extension. For a native build, install the matching extension once.

```sh
build/resume/query_checkpoint --install-ducklake
python3 tools/query_checkpoint/checkpoint.py start-ducklake /mnt/jobs/run-42 /mnt/warehouse/lake.duckdb facts --schema main
python3 tools/query_checkpoint/checkpoint.py status /mnt/jobs/run-42
python3 tools/query_checkpoint/checkpoint.py resume /mnt/jobs/run-42
```

For an active warehouse, submit through the **process that owns the writable DuckLake attachment**. Call the Python API after committing the input changes. A sibling connection exports committed metadata, including inline rows, while the original connection stays open. The caller receives the pinned snapshot ID after publication.

```python
from checkpoint import prepare_ducklake  # tools/query_checkpoint on sys.path

snapshot = prepare_ducklake(
    writer_connection, "/checkpoint/batch-42", "facts",
    sql="SELECT k, count(*), sum(v) FROM lake.main.facts GROUP BY k",
)
```

A retry with the same job ID reuses the originally selected snapshot. The submitter records the source catalog path, table UUID, schema, version and cadence before copying the input. Give each new submission a new job ID. A shared lock prevents two submitters or workers from publishing the same job concurrently.

Pass the actual warehouse SQL to this API. It admits the aggregate shown above, checks the table and both column types, and raises on other shapes before publishing a job. A planner can check syntax eligibility separately with `checkpoint.py admit-ducklake facts --sql "$sql"`. Final type checking happens with the live attachment. A model that groups daily revenue by date and channel, for instance, requires an ordinary warehouse executor even when it contains no CTE. The API and CLI are opt-in entry points.

Each job copies the active **local data files and delete files** for its table at that snapshot, including Puffin deletes, and rewrites the private catalog to use them. Source storage must retain the selected immutable objects through successful submission. Afterwards the warehouse may vacuum or replace them. Each native restart checks the private catalog and every private object's SHA-256 before resuming. A corrupted private object fails the attempt. Recover it from a trusted copy that matches its recorded digest.

Allow PVC space for the private catalog and all selected compressed objects, the SQLite state and rollback journal, and a pending result alongside any previously published result. Submission reads and writes the selected input once per private copy. Each native launch adds one complete input read for verification, including completed files. Keep the job at the same absolute mount path on replacements and protect it against concurrent external edits. This implementation supports local DuckDB-backed metadata and POSIX-accessible files. Remote object URIs and PostgreSQL catalogs require a separate integration.

In three local Linux ARM64 trials at 1 vCPU and 1 GiB, preparing a 6,291,456-row table with one 54.4 MiB Parquet file took 0.64–1.05 seconds and added 54.4 MiB of private object data per job, plus metadata. The source was mounted from the host and the destination was a Docker volume. The eviction benchmark also reports `prepare_seconds` and `private_input_bytes` for measurements on a warehouse PVC. [Pinning measurements](measurements/ducklake-private-pin-linux-arm64.jsonl)

The DuckLake reader applies field-ID mapping, defaults and deletes. The job stores the next file ordinal and next row-group number with the partial aggregates. After verifying the private object hashes, the query scan skips completed files. Inside the current Parquet file it uses metadata to skip decoding completed row groups. Each catalog-resident inline table is one checkpoint unit. In the trace, a DuckLake cursor is `(file_ordinal << 32) + row_group`. The `status` command reports the two fields separately.

## What survives eviction

- For single-file Parquet, the controller hashes the input at ingestion. Each worker checks the job's query, executable fingerprint, input identity, size and modification time. The storage owner must protect the ingested file from modification or replacement. Restoring intentionally avoids a second hash pass over the Parquet data.
- The worker acquires an exclusive kernel file lock for the job. It reads the checkpoint, checks its SHA-256 digest and bounds, loads the saved group summaries and initializes the Parquet scan cursor directly. Workers can use different scratch directories. DuckLake jobs require the original job mount path.
- Each generation writes the cursor, aggregate payload, checksum, completion flag and pending control acknowledgements in one synchronous SQLite transaction. A kill during the write recovers the preceding generation. A kill after commit recovers the newly committed generation even if the original worker never returned a result.
- The payload uses 33 bytes per distinct key in a fixed little-endian representation. It includes validity bits for both the key and sum. The SQL output uses the worker’s tab-separated result format. Output delivery may be repeated if a client retries after losing its connection.
- The job directory must survive the pod and provide POSIX file locking, SQLite rollback-journal locking, atomic rename and durable synchronization. Mount it on the replacement only once the original writer has released its lock. An unplanned stop can repeat up to one interval of input, including the partially decoded group. With the default settings, recovery uses the last shutdown checkpoint or starts at the beginning if none was saved.

The worker holds the complete group summary in memory and rewrites it at each save. Merging a nonempty interval can temporarily hold the saved rows, interval rows and their combined result. Both RAM and SQLite's maximum blob size limit cardinality. The worker requires the same executable bytes on resume. Globs, Hive partition paths, mutable inputs, joins, windows, external sorting, spilling and parallel pipelines are outside this proof. Applying this to another physical operator requires a recoverable input position and a serializable representation of all state that affects its remaining output.

## Verify recovery

The tests use a stock DuckDB Python release as an independent result oracle. Compare the complete row set, number of rows and all SQL types. A trace from inside the reader loop records the actual row group after its first chunk was decoded.

```sh
uv run --no-project --python 3.12 --with duckdb==2.0.1 python tools/query_checkpoint/test_recovery.py
build/resume/query_checkpoint --install-ducklake
uv run --no-project --python 3.12 --with duckdb==2.0.1 python -m unittest discover -s tools/query_checkpoint
uv run --no-project --python 3.12 --with duckdb==2.0.1 python tools/query_checkpoint/benchmark.py --repeats 3
```

The suite exercises a live kill, deterministic mid-group kills, interrupted SQLite transactions, lost acknowledgements, final publication, multiple replacements, concurrent workers, graceful pause, input and build mismatches, state corruption and SQL edge cases. Each attempt gets a new working directory. `DUCKDB_CP_TRACE=1` enables diagnostics on stderr. The test-only `DUCKDB_CP_STOP=mid_group:6` stops the process immediately after consuming its first decoded chunk of group 6. Use `write:N` and `committed:N` around a checkpoint, `output_write:N` and `output_commit:N` around the completion receipt at the end cursor, or `output_rows:N` after emitting a result chunk containing the Nth row.

The DuckLake suite uses the public CLI and independently calculates all result rows and SQL types with stock DuckDB at the selected snapshot. It covers historical writes, both Parquet and Puffin deletes, inline data and flushes, compaction, partitioning, schema evolution, expiration with retained files, missing objects, copied-catalog corruption, and repeated worker replacement. Separate fault tests make an already checkpointed file unavailable and damage an already checkpointed row group. Both replacements must still return the original snapshot result. All 39 DuckLake recovery tests and 21 single-file recovery tests passed on macOS and Linux ARM64. On the fork, 41 upstream DuckLake SQL tests passed 1,638 assertions.

The benchmark reports JSON lines. It checks each result against stock DuckDB, tests the native plan and the resumable plan at several cadences, and kills workers 25%, 50% and 75% through the scan. It reports elapsed time including worker startup, time to first decode, query, restore and checkpoint durations, peak resident memory, cumulative serialized payload bytes, SQLite file size and the work repeated on restart. Serialized bytes exclude filesystem and journal overhead.

### Uninterrupted query time compared with stock DuckDB 2.0.1

On a local macOS ARM64 host we compared the previous worker (`bf7b4f14e5`) with the notification-enabled worker, ordinary execution in the updated fork, and the stock 2.0.1 release. All four ran one thread on the same DuckLake snapshot. Each input contained 1,048,576 rows in 64 row groups. The previous and updated workers had byte-identical private data objects. Each query returned the same types and rows as stock. Every uninterrupted resumable run finished with generation, saved cursor and payload bytes all zero.

| Distinct grouping keys including NULL | Stock | Updated fork, ordinary | Previous fork, resumable | Updated fork, resumable | Change vs. previous | Change vs. stock |
|---|---:|---:|---:|---:|---:|---:|
| 2,049 consecutive | 17.97 ms | 18.58 ms | 19.79 ms | 18.16 ms | −8.3% | +1.0% |
| 65,537 consecutive | 29.39 ms | 29.36 ms | 30.72 ms | 29.18 ms | −5.0% | −0.7% |
| 65,537 widely distributed | 25.29 ms | 24.97 ms | 27.23 ms | 26.29 ms | −3.5% | +3.9% |

Each cell is the median of 12 measured runs after one warm-up per mode. Execution order rotated, each process started with fresh job metadata, and row-group tracing was off. DuckDB’s JSON profiler measured SQL through result materialization using the C++ connection API. These times exclude submission, worker startup, input verification, control setup, stdout and the completion receipt. The sparse-key case still took 1.32 ms longer than ordinary execution in the same binary. [Individual query timings including warm-ups](measurements/reader-notification-ducklake-macos.csv)

In a separate first-save test, the worker received `SIGTERM` during the penultimate 262,144-row group of a DuckLake input with 2,097,152 rows and 1,048,576 distinct keys. All three attempts saved one 33 MiB aggregate and paused at the next boundary. Signal to durable pause took 0.277–0.304 s on local storage. This measures worker time after signal delivery. The Karpenter notice and EBS latency require a staging measurement. [Individual shutdown timings](measurements/shutdown-first-save-ducklake-macos.jsonl)

```sh
python3 tools/query_checkpoint/benchmark_eviction.py --ducklake --keys 1048576 \
    --row-group-size 262144 --shutdown-only --repeats 3
```

### Historical uninterrupted timings with per-boundary SQLite polling

The stock release, the fork’s ordinary query path (`--native`), and the fork’s default resumable worker each ran the same `GROUP BY k` with `count(*)` and `sum(v)`. All three used one thread and the same pinned DuckLake snapshot on macOS ARM64. Each input contained 1,048,576 rows in 64 Parquet row groups. The stock engine came from the DuckDB 2.0.1 release wheel (source revision `8d78114e90`). Each engine executed through the C++ connection API.

| Distinct keys including NULL | Stock | Fork, ordinary | Fork, resumable | Resumable vs. stock |
|---|---:|---:|---:|---:|
| 2,049, consecutive | 19.80 ms | 20.05 ms | 21.98 ms | +11.0% |
| 65,537, consecutive | 31.18 ms | 29.78 ms | 31.40 ms | +0.7% |
| 65,537, widely distributed | 28.38 ms | 26.75 ms | 29.04 ms | +2.3% |

Each median uses nine measured runs after one warm-up. Execution order rotated, and each process started from fresh job metadata. Times use DuckDB’s JSON profiler (`query.total_time`) through SQL result materialization. They exclude job preparation, worker launch, pre-query input verification, output delivery and the completion receipt. Row-group tracing was disabled. Every run matched stock’s typed rows. Every resumable job completed with generation zero and zero saved aggregate bytes. Against ordinary execution in the same fork binary, resumability added 1.6–2.3 ms on these inputs. [Individual timings](measurements/shutdown-only-stock-ducklake-macos.csv)

### Historical DuckLake timings with a mandatory final checkpoint

The physical-plan tests compare the operator DuckDB actually executed on each input with the one it used in ordinary execution. The Parquet fixtures exercise both `PERFECT_HASH_GROUP_BY` and `HASH_GROUP_BY`. The pinned DuckLake fixture selected `HASH_GROUP_BY` in both modes. [Physical-plan tests](test_native_group_by.py)

These medians use the local macOS ARM64 worker, one thread, one pinned DuckLake table, 1,048,576 input rows and 64 row groups. Each case had a warm-up and five measured runs in rotating order. The ordinary column uses the same executable and pinned input. The resumable column before saving measures a single statement through scan, request polling, aggregation and result materialization. The final-save column also includes sorting the group summaries, their durable SQLite publication and preparing the returned result. All outputs matched stock DuckDB, including SQL types. Workers ran with row-group tracing enabled. Submission, input verification, process startup and writing stdout are outside these timers. [Individual DuckLake timings](measurements/native-group-by-ducklake-macos.csv)

| Grouping keys including NULL | Ordinary query in the fork | Resumable query through aggregation, before final save | Resumable including final save | Cached custom aggregate including final save |
|---|---:|---:|---:|---:|
| 2,049 consecutive | 19.2 ms | 22.5 ms | 23.8 ms | 21.7 ms |
| 65,537 consecutive | 30.7 ms | 35.1 ms | 51.3 ms | 41.9 ms |
| 65,537 widely distributed | 27.0 ms | 31.7 ms | 48.3 ms | 63.5 ms |

With a cadence of eight, each DuckLake run wrote nine generations, including the final one. The resumable worker executed one native aggregate per generation. Median times for that cadence were 46.3, 200.1 and 214.2 ms respectively. The previous cached worker took 29.4, 156.8 and 192.2 ms. Each new interval incurs binding, scan initialization and merging with the saved groups. These measurements do not establish a two-minute drain deadline on EKS. To inspect the physical plan of the last executed interval, set `DUCKDB_CP_PROFILE` to an absolute path ending in `.json` when launching the worker.

#### What runs before a save

In this earlier build, the timer stopped before the worker sorted, merged and published the partial groups. On a fresh DuckLake job, the timed scan recorded a digest of the input file order in SQLite so a cursor can identify the same file on restart. At row-group boundaries the scan checks the in-memory termination flag and polls SQLite for external save requests.

A diagnostic build returned the native SQL result directly and skipped final publication. Each run started from the same pinned input and fresh generation-zero metadata. All rows and types matched stock DuckDB, and every run ended with cursor, generation and payload length all zero. The figures below are median statement times from eight measured runs in rotating order after a warm-up, with row-group tracing disabled. The last column also skips the input-layout check and external request polling for diagnosis. [Per-run measurements](measurements/native-group-by-before-save-macos.csv)

| Grouping keys including NULL | Ordinary query | Resumable, zero checkpoints | Resumable with both checks bypassed |
|---|---:|---:|---:|
| 2,049 consecutive | 18.66 ms | 21.81 ms | 19.17 ms |
| 65,537 widely distributed | 26.72 ms | 30.13 ms | 29.02 ms |

Across these fixtures the 65 request checks took 1.13–1.22 ms in total. Binding the file order took 0.98–1.06 ms. Separate operator profiles of the distributed-key query spent 10.61 ms in ordinary hash aggregation and 10.51 ms in resumable hash aggregation. Their input scans took 12.29 ms and 15.03 ms respectively. These local timings include ordinary run-to-run variation.

### Historical benchmark of the custom aggregate

On an arm64 macOS host, three runs of the default benchmark used 1,048,576 rows, 64 row groups and 2,049 distinct keys including NULL. Median timings below came from a development machine with other builds running. Query time includes binding, optimization, execution and result materialization. Worker startup includes hashing the executable.

| Plan or checkpoint cadence | Query time | Worker wall time | Snapshots including final | Total serialized state |
| --- | ---: | ---: | ---: | ---: |
| Native DuckDB | 33.4 ms | 372 ms | 0 | 0 B |
| Events and final only | 63.6 ms | 398 ms | 1 | 67,617 B |
| Every 4 groups | 70.7 ms | 399 ms | 16 | 1,081,872 B |
| Every 8 groups | 76.0 ms | 400 ms | 8 | 540,936 B |
| Every 16 groups | 66.6 ms | 364 ms | 4 | 270,468 B |

At cadence 8, kills during groups 16, 32 and 48 each repeated one partially decoded group. Their replacements skipped 16, 32 and 48 full groups respectively. Median launch-to-first-decode times were 329, 314 and 311 ms. The standalone state restoration step took under 1 ms at this cardinality.

### Checkpoint overhead and asynchronous writes

The following timings are the baseline before the group lookup and checkpoint serialization changes. One local ARM64 macOS worker scanned 1,048,576 rows in 64 Parquet row groups. The table shows median query times across five runs after warm-up. The native and resumable columns used the same grouping keys and produced the same typed results.

| Distinct keys | Native query | Resumable with final save only | Resumable with a save every 8 groups |
| ---: | ---: | ---: | ---: |
| 2,049 | 18.5 ms | 42.1 ms | 51.6 ms |
| 65,537 | 28.1 ms | 89.7 ms | 276.0 ms |

Each save rewrites the accumulated groups. Over eight saves, the smaller aggregation serialized 0.52 MiB and the larger one serialized 16.50 MiB. The [individual timing samples](measurements/parquet-overhead-macos.json) also record whole-worker CPU, elapsed time, and peak RSS.

The current scan waits for each checkpoint to commit. A proposed asynchronous design would capture an immutable aggregate buffer and its matching cursor at a row-group boundary. One background writer could checksum and commit that buffer while the query scans the next group. The scan would wait at the following checkpoint boundary if the writer fell behind. A pause or final result would wait for the required commit. Capturing the buffer still takes time and memory. This design has yet to be implemented or benchmarked.

### Historical comparison after caching custom group lookups

The earlier experimental worker cached frequently used group addresses in a bounded 1 MiB lookup table on 64-bit hosts. It wrote typed output vectors and encoded each 33-byte checkpoint record in one append. Its ordered group map held every key, and every save waited for durable commit.

These are median query times in milliseconds for a local DuckDB-backed DuckLake on ARM64 macOS. The native column runs the ordinary plan on the same pinned input with one thread. The baseline worker is from commit `959463e086`. Each column has one warm-up and five measured runs in rotating order. Every run checked all result rows and SQL types against stock DuckDB. Query time excludes job preparation, input verification, process startup and client delivery.

| Grouping keys | Native | Before, final save only | After, final save only | After, save every 32 row groups | After, save every 8 row groups |
|---|---:|---:|---:|---:|---:|
| 2,048 consecutive keys and NULL | 19.7 | 48.3 | 22.9 | 27.0 | 30.4 |
| 65,536 consecutive keys and NULL | 29.3 | 81.9 | 44.1 | 66.7 | 157.7 |
| 65,536 widely distributed keys and NULL | 25.8 | 140.4 | 74.0 | 95.1 | 210.0 |

The fixture uses 1,048,576 rows in 64 data row groups. Non-null keys cycle through 2,048 or 65,536 values. The distributed case hashes those same 65,536 values into signed BIGINTs. For the larger consecutive-key case, median time outside the instrumented final save was 31.6 ms, compared with 29.3 ms for native execution. For the distributed keys those figures were 56.8 and 25.8 ms. Workload selection therefore needs to account for key distribution as well as cardinality and storage throughput. The CSV includes matching Parquet controls, per-run timing and peak worker memory. [Individual measurements](measurements/group-lookup-macos.csv)

### Historical custom-aggregate timings with zero saved progress

The worker in this earlier experiment published a final checkpoint even with `--every 0`. To isolate execution, two benchmark-only builds skipped the final publication and returned the result directly. The private builds used the same input, one thread and the same query timer. The request queue was empty. Each run matched stock DuckDB’s rows and SQL types and left the durable generation, cursor and payload length at zero. Job preparation and input verification were outside the timer.

These are median milliseconds across eight runs after warm-up, with rotating treatment order. The first two columns use ordinary execution in the same fork binary, with the checkpoint optimizer hook disabled or enabled. The last two columns opt in to resumable aggregation.

| Grouping keys | Ordinary, hook off | Ordinary, hook on | Resumable, pushed fork | Resumable, local optimization |
|---|---:|---:|---:|---:|
| 2,048 consecutive keys and NULL | 18.2 | 18.2 | 46.1 | 19.7 |
| 65,536 consecutive keys and NULL | 29.4 | 29.0 | 62.4 | 29.3 |
| 65,536 distributed keys and NULL | 25.4 | 25.6 | 119.0 | 48.3 |

Original per-run timings include job preparation time and worker wall time as separate columns. [Zero-checkpoint measurements](measurements/no-query-checkpoint-macos.csv)

A second experiment changed one part of the pushed worker at a time. With 65,536 widely distributed keys plus NULL, the pushed resumable operator took 117.5 ms. Disabling request polling at row-group boundaries gave 117.3 ms. Caching group lookups alone gave 51.5 ms while retaining request polling, the original sum and result emission. Ordinary execution took 26.4 ms. DuckDB planned a hash group by for this fixture and a perfect hash group by for the smaller consecutive-key fixture. The pushed resumable operator uses an ordered tree for both and looks up the group for each input row. [Lookup and polling measurements](measurements/no-query-checkpoint-lookup-macos.csv)

### Sizing a small worker for eviction

For the supported one-file `GROUP BY`, start with a one-worker pod limited to 1 vCPU and 1 GiB. A provisional routing rule is to flag a job at 3 million distinct grouping keys and split it or give it more memory above 4 million. The current worker saves 33 bytes of aggregate state per key and also needs memory for the live aggregation and SQLite. These thresholds come from the earlier custom aggregate. The native aggregate and its merge step need fresh Linux memory and simultaneous-drain measurements before applying these thresholds.

The shipped Linux ARM64 worker ran in a Docker cgroup with one CPU, a 1 GiB hard memory limit, swap disabled, and a local Linux volume. Each successful trial saved a full-size checkpoint, updated almost every key, received `SIGTERM` partway through a 16,384-row Parquet row group, committed a second checkpoint, and exited. The harness checked the durable cursor, status, and payload size afterward.

| Live keys | Checkpoint payload | Signal to durable commit | Peak worker RSS |
| ---: | ---: | ---: | ---: |
| 1,048,576 | 33 MiB | 0.33–0.38 s | 196 MiB or less |
| 3,145,728 | 99 MiB | 1.07–1.12 s | 520 MiB or less |
| 4,194,304 | 132 MiB | 1.40–1.45 s | 683 MiB or less |
| 5,242,880 | 165 MiB | 1.80–1.90 s | 845 MiB or less |
| 5,767,168 | 181.5 MiB if serialized | Kernel OOM kill before the first save | — |

All tested sizes from 5,767,168 through 8,388,608 keys failed with a cgroup OOM kill. For admission, estimate the number of distinct grouping keys. For a running job, `checkpoint.py status` exposes `state_bytes`. Dividing by 33 gives the exact key count at the last committed checkpoint. The live count can grow between checkpoints.

To repeat the timing inside the target CPU and memory limits, select a directory on the actual PVC. Run representative concurrent workers on the same storage if several pods normally drain together.

```sh
uv run --no-project --python 3.12 --with duckdb==2.0.1 python tools/query_checkpoint/benchmark_eviction.py \
  --directory /mnt/jobs --keys 1048576 3145728 4194304 --repeats 10
```

To measure DuckLake on the same volume, add `--ducklake` to the benchmark command. This generates the fixture through the DuckLake writer and times a SIGTERM during the second pass over its keys. In three runs on the shipped Linux ARM64 image with 1 vCPU, a 1 GiB limit, no swap and a local Docker volume, 1,048,576 keys committed in 0.324–0.329 seconds. At 4,194,304 keys the 132 MiB save took 1.42–1.51 seconds from signal to commit, the worker exited within 2.52 seconds, and peak worker RSS was 720 MiB or less. These timings exclude job submission and pod scheduling. [DuckLake timing samples](measurements/ducklake-eviction-linux-1cpu-1gib.jsonl)

For an initial deadline estimate, divide the state bytes by the effective checkpoint throughput measured under load. Use payload bytes divided by the wall time for a complete save, including serialization, SQLite journaling and sync. For 4,194,304 keys, a 132 MiB payload consumes 120 seconds at 1.1 MiB/s, or 20 seconds at 6.6 MiB/s. Allow additional time for notice delivery, reaching a row-group boundary, an in-flight checkpoint, and shutdown. Measure the tail of signal-to-commit time in production. A periodic checkpoint on surviving storage lets the replacement replay from the preceding cursor when the last save misses its deadline.

With more memory, the current representation also imposes a size ceiling. The SQLite library in the shipped Linux image has a 1,000,000,000-byte row limit, so the payload and row metadata must fit just under 30.31 million keys. An unrestricted macOS ARM64 run at 30,294,016 keys saved 999,702,528 bytes in 10.73 seconds from signal to commit and peaked at 4.24 GiB of worker RSS. The small-pod limit arrives much earlier.

## Two-node Kubernetes test

```sh
docker build -t duckdb-query-checkpoint:proof -f tools/query_checkpoint/Dockerfile .
uv run --no-project --python 3.12 --with duckdb==2.0.1 python tools/query_checkpoint/kind_smoke.py
uv run --no-project --python 3.12 --with duckdb==2.0.1 python tools/query_checkpoint/kind_smoke.py --ducklake
```

The DuckLake variant uses two data files and a delete, then commits new data to the source after killing the original worker. In the Linux ARM64 run, the replacement on the other node decoded groups 4–12 of the first file and groups 0–12 of the second. All 67 result rows and their three SQL types matched the original snapshot. Both pods had limits of one CPU and 1 GiB.

The smoke test creates an isolated two-node kind cluster with a temporary kubeconfig, runs the query on one node, force-deletes its pod while group 6 is in flight, and starts the replacement on the other node. It compares every result row and type with stock DuckDB and requires the replacement trace to start at group 4. The local persistent volume exposes the same host directory on both nodes. The script removes its cluster afterward. Pass `--node-image` to use a cached kind node image. If Docker runs in a VM, `--shared-parent` selects a directory mounted at the same absolute path on the host and in the VM.

In a verified Linux ARM64 run with 49,169 input rows, the original pod stopped after its first chunk of group 6. The replacement decoded groups 4 through 12 in order. All 68 output rows and their three SQL types matched the stock result. The process-level suite also passed on macOS and Linux ARM64. Seven upstream aggregation and Parquet regression cases passed 250 assertions on the fork.

For a Karpenter deployment the replacement needs the same worker image and surviving storage with these semantics. A termination notice can trigger `checkpoint --pause`, or Kubernetes can signal the worker directly. Recovery after an abrupt node loss uses the same committed state. AWS CSI recovery, storage fencing after a network partition and Karpenter interruption handling still need live-environment validation.

### Kubernetes Job retries

When the writer has prepared the job on its PVC, use the catalog path and snapshot ID from submission. Omitting `--every` on a retry reuses the interval recorded for that job, including jobs prepared with a positive interval. A replacement only needs the prepared job and the same image. The original warehouse can be offline.

```sh
run-ducklake /checkpoint/batch-42 /checkpoint/warehouse.duckdb facts --snapshot 42 --pause-budget 90
```

A submitter using an **offline, closed catalog** can instead run `checkpoint.py identify-ducklake CATALOG TABLE --snapshot N` once and pass its output as `--submission-sha256` in every attempt's `run-ducklake` arguments. The fingerprint covers the catalog file, snapshot, table identity and selected object contents. Keep the export immutable between fingerprinting and first publication. Even an unrelated change to the catalog file can require a new fingerprint. Fingerprinting reads and temporarily stages the selected objects, then the first attempt repeats that work to publish the job. Replacements verify the supplied identity against the job on the PVC.

Set `restartPolicy: Never` for each attempt. On SIGTERM the managed runner gives the worker up to `--pause-budget` seconds (default 90) to finish a save. After that it requests SIGKILL and returns retry code 75 when the child exits. A signal while preparing a cold job cancels the unpublished attempt. No watchdog can bound kernel I/O stalls, guarantee notice delivery or provide two minutes after Kubernetes signals the pod. Configure the budget below the actual remaining grace period, after any preStop work. The Kubernetes supervisor defaults the pod grace period to 120 seconds and sets the default worker budget to the smaller of 90 seconds and grace minus five seconds, with a floor of zero.

On new jobs, an uninterrupted scan reads the process's `SIGTERM` flag and one shared notification byte at each row-group boundary. The worker checks the durable request queue once before scanning. A manual `checkpoint` command sets the byte before it commits its request to a separate SQLite database. A short file lock protects that sequence. When the reader sees the byte it tries the lock without waiting, then verifies the request in SQLite. A stale notification is cleared. A replacement reconstructs the notification from the queue before scanning. Jobs created without the notification file retain per-boundary polling.

Use the matching `checkpoint.py checkpoint` command or `checkpoint.request()` API on the worker's job volume for manual requests. The worker and sender need coherent POSIX shared mappings and `flock` on that volume. A request can enter the queue while the aggregate database is locked. A timeout after insertion leaves it queued. If a pause arrives during a periodic save, the worker can acknowledge the generation just committed and exit at that cursor. Shutdown still waits for a durable save.

When periodic saves are enabled, repeated interrupted starts at the same cursor shorten the interval to one row group. If three consecutive retries still start at that cursor, it exits with code 78 to request stable capacity. The managed runner also counts ungraceful losses before the scan starts, including losses during private input verification. Run the supervisor with the original Job JSON, a dedicated on-demand node pool and an accessible PVC in a compatible zone. It submits the primary Job, observes it, and can submit one stable Job after interrupted retries. It checks Job identity on supervisor restart. The on-demand pool must satisfy the remaining affinity, taints and resource requests in the template. The client needs permission to create and read Jobs and list Pods in the namespace.

For example, `batch-42.json` can use the prepared job above. Substitute the actual image digest, primary node pool and PVC name. Both pools need access to the image and PVC.

```json
{
  "apiVersion": "batch/v1",
  "kind": "Job",
  "metadata": {"name": "batch-42"},
  "spec": {"template": {"spec": {
    "restartPolicy": "Never",
    "nodeSelector": {"karpenter.sh/nodepool": "warehouse-spot"},
    "containers": [{
      "name": "worker",
      "image": "REGISTRY/duckdb-query-checkpoint@sha256:IMAGE_DIGEST",
      "args": ["run-ducklake", "/checkpoint/batch-42", "/checkpoint/warehouse.duckdb", "facts",
               "--snapshot", "42"],
      "resources": {"requests": {"cpu": "1", "memory": "1Gi"}, "limits": {"cpu": "1", "memory": "1Gi"}},
      "volumeMounts": [{"name": "jobs", "mountPath": "/checkpoint"}]
    }],
    "volumes": [{"name": "jobs", "persistentVolumeClaim": {"claimName": "warehouse-jobs"}}]
  }}}
}
```

```sh
python3 tools/query_checkpoint/kubernetes_job.py batch-42.json \
    --context "$STAGING_CONTEXT" --namespace "$JOB_NAMESPACE" --stable-pool "$ON_DEMAND_POOL"
```

The runner verifies the size and SHA-256 of `result.tsv` against a receipt tied to the job’s last checkpoint checksum. A retry can reuse a verified result file. If the file is missing or corrupt, the runner regenerates it from the last checkpoint and pinned input, then publishes it with sync and atomic rename. Reading a valid completed result through the runner costs one result-file hash pass. External consumers still need a delivery acknowledgement or deduplication. Keep the original image for unfinished jobs created by an older native worker. Each job pins the executable hash. Managed preparation uses a job-specific scratch directory on the PVC. After a hard kill the next attempt reclaims its abandoned private copies under the job lock.

### Interruption tests

Run the controller suite with the built image and a host Python containing stock DuckDB 2.0.1. It creates a disposable kind cluster, runs each original and replacement as attempts of the same Kubernetes Job, and compares all types and rows against a stock DuckDB query. The cases interrupt catalog pinning, a row group, a graceful pause, the completion receipt commit and result-file publication. A separate case exercises the Kubernetes eviction API. A fallback case drives repeated interruptions until a second Job runs on a node labelled for on-demand capacity. The node-loss case kills the disposable kind worker node and removes its Kubernetes Node object to model the cloud controller. All kind nodes mount the same host directory.

```sh
python3 tools/query_checkpoint/test_controller.py --image duckdb-query-checkpoint:proof
```

In the preceding build, all seven cases completed on Linux ARM64 with the same Job template on every attempt. All 102 output groups and their SQL types matched stock DuckDB at snapshot 2, even though a later snapshot already existed. The graceful and eviction cases resumed at group 7. After the kind worker node was killed during group 6, the replacement on the other node resumed at group 4. Its first resumed group was observed 53.45 seconds after Docker recorded the old node's exit. The nodes shared a host directory. [Controller measurements](measurements/kind-controller-linux-arm64.jsonl)

The Linux pressure suite launches three containers together, each limited to one CPU and 1 GiB without swap. By default it verifies 262,144-row groups in the generated DuckLake files. It interrupts workers mid-group and at a checkpoint transaction whose pause decision has already been made. The disk-full cases use privileged local test containers to mount private ext4 loopback images. They reserve space until 64 KiB remains and release the reservation before recovery. After each fault it resumes the job and checks every key, count, sum and result type. Set `--device` to the Docker daemon's device backing its local volumes.

```sh
python3 tools/query_checkpoint/test_drain_pressure.py --image duckdb-query-checkpoint:proof --device /dev/vda
python3 tools/query_checkpoint/test_drain_pressure.py --image duckdb-query-checkpoint:proof --device /dev/vda \
    --scenarios slow-group --keys 3145728 4194304 --write-mib 2 --deadline 120
```

For a staging EKS run, publish the image for the pool architecture, select a dedicated disposable Karpenter pool and use the warehouse storage class. The harness creates a temporary namespace and RWO PVC, seeds a synthetic DuckLake warehouse and reports the exact node and EC2 provider ID when the first job reaches its checkpoint. Apply the disruption to that target through the staging environment's authorized fault tooling while the harness observes recovery. The PVC and namespace are deleted during cleanup. A storage class with a Retain policy keeps the underlying volume.

```sh
python3 tools/query_checkpoint/test_controller.py --context "$STAGING_CONTEXT" \
    --node-pool "$TEST_NODE_POOL" --storage-class "$WAREHOUSE_STORAGE_CLASS" \
    --stable-pool "$ON_DEMAND_POOL" --image "$CHECKPOINT_IMAGE_DIGEST" \
    --cases stable-fallback consolidation spot abrupt --timeout 1200
```

For consolidation, allow Karpenter to consolidate the reported node and retain the Karpenter event with its reason. For Spot, use an AWS FIS Spot interruption targeted to the reported instance and retain the interruption notice timestamp and experiment ID. For abrupt loss, remove power to the disposable instance through an approved fault that cuts off the worker before SIGTERM. EC2 supports terminating a test instance with the OS shutdown skipped. The test requires an automatic replacement on a different node, the expected saved cursor, and the original snapshot's exact result. Join the harness's Unix timestamps with the AWS notice, actual node loss and EBS CSI detach/attach events to measure notice-to-durable-save and node-loss-to-first-resumed-group independently. The reported time until verification includes test overhead. [Karpenter disruption](https://karpenter.sh/docs/concepts/disruption/), [AWS FIS Spot interruption procedure](https://docs.aws.amazon.com/fis/latest/userguide/fis-tutorial-spot-interruptions.html) and [EC2 termination methods](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instance-terminate-methods.html).


### Measured interruption envelope

The preceding build recorded 23 Linux ARM64 worker attempts with 1 vCPU, 1 GiB and no swap per worker. The fixture had 3,145,728 or 4,194,304 distinct keys, two rows per key, 262,144 rows per row group and a full periodic checkpoint before the interruption. Time begins when the experiment signals the worker. It excludes notification delivery, Kubernetes scheduling and storage attachment. The device caps apply to each worker and include SQLite journal traffic. [Individual pressure results](measurements/drain-pressure-linux-arm64.jsonl)

| Storage condition | Simultaneous jobs | Attempts | Signal to durable pause | Recovery result |
|---|---:|---:|---|---|
| Local volume with no configured throttle | 3 | 6 | 1.43–4.34 s | All six returned the exact result |
| 8 MiB/s per worker, mid-group or late in a save | 3 | 6 | 39.04–53.62 s | All six returned the exact result |
| 8 MiB/s per worker, early in an in-progress save | 3 | 3 | 63.36–84.35 s | All three returned the exact result |
| Local volume capped at 2 MiB/s per worker | 2 | 2 | Both exceeded the 120 s deadline | SIGKILL at the deadline, recovery from cursors 12 and 16 |
| Private ext4 volume with 64 KiB free | 3 | 6 | All six pause saves hit ENOSPC | After space was freed, all six returned the exact result |

In the early-write case, each worker received SIGTERM with 1.70 MiB in its new rollback journal. It finished that periodic save, processed the next group and made a second durable save for the pause. At 4,194,304 keys this took 84.35 seconds from signal to durable pause. With the 2 MiB/s cap, process exit was observed about 131 seconds after SIGTERM. The harness sent SIGKILL at its 120-second cutoff. A full-save deadline and a correct recovery are separate properties. Recovery uses the last checkpoint on surviving storage, or replays from the beginning if the job has never saved. These samples describe the tested query and devices. EKS, EBS CSI and Karpenter timing require a staging measurement.

### Recovery after the fixes

All 81 tests in the query checkpoint suite passed on macOS ARM64. The upstream DuckDB aggregation and Parquet selection passed 250 assertions in seven cases. The upstream DuckLake selection passed 1,638 assertions in 41 cases. The fork regressions include a still-open warehouse writer, a catalog replaced at the same path and snapshot number, equal-length object changes, lost preparation and result acknowledgements, a corrupted published result, queue contention, and repeated losses before or during scanning.

Eight Kubernetes cases returned the 102 expected groups and matching SQL types at snapshot 2. Forced interruptions produced exit 78 on the first node, then a supervised Job finished on a second node labelled for on-demand capacity. Restarting the supervisor adopted the completed Job. In the abrupt kind node-loss case, the replacement first decoded group 4 about 57.8 seconds after Docker recorded the original node's exit. The kind nodes shared host storage. [Kubernetes results](measurements/ducklake-job-recovery-kind-arm64.jsonl)

All 23 Linux pressure attempts recovered the exact results with one vCPU and 1 GiB per worker, 3,145,728 or 4,194,304 distinct keys and 262,144-row groups. Each experiment interrupted two or three workers together. Separate experiment groups shared the Docker Desktop host. The native fault harness allowed 120 seconds from signal for these measurements. The managed runner has its own configurable shutdown budget. [Per-attempt measurements](measurements/ducklake-drain-recovery-linux-arm64.jsonl)

| Storage and signal point | Attempts | Signal to durable pause | Outcome |
|---|---:|---|---|
| Local volume, mid-group or late in a save | 6 | 0.10–2.14 s | All paused |
| 8 MiB/s, mid-group | 3 | 26.42–35.11 s | Saved at the next group boundary |
| 8 MiB/s, early in the current save | 3 | 24.66–32.93 s | Acknowledged the same generation |
| 8 MiB/s, late in the current save | 3 | 0.04–3.85 s | Acknowledged the same generation |
| 2 MiB/s, mid-group at 3,145,728 keys | 1 | 102.76 s | Paused before the 120 s cutoff |
| 2 MiB/s, mid-group at 4,194,304 keys | 1 | Exceeded 120 s | Replayed from durable cursor 16 |
| 64 KiB free, aggregate still needs to be written | 3 | Save failed with ENOSPC | Recovered after space was freed |
| 64 KiB free, aggregate already written | 3 | 0.15–0.23 s | Acknowledged the same generation |

At 4,194,304 keys, an early-in-save interruption on the 8 MiB/s device took 32.93 seconds in this run. The preceding build took 84.35 seconds in the corresponding test. Recording pause status on a small, separate SQLite page lets the worker finish the save already underway. At 2 MiB/s both jobs exceeded the managed runner’s default 90-second budget. The 3,145,728-key job fit in the native harness’s 120-second window on this run and exceeded it in the preceding build. Use a prior durable checkpoint for recovery when that margin is too small. No production EKS, EBS CSI or Karpenter timings are included in these measurements.
