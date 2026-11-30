# Resuming a running DuckDB query

This fork of DuckDB v2.0.1 can restart a Parquet aggregation in a fresh process after `SIGKILL`. It checkpoints while the aggregation is consuming input. Each snapshot contains the partial groups and the next row group to decode. The worker can also checkpoint on request and pause for a planned eviction.

The supported SQL takes one immutable local Parquet file, two nullable physical `BIGINT` columns and one thread.

```sql
SELECT k, count(*), sum(v) FROM read_parquet(?) GROUP BY k
```

A pre-optimizer callback recognizes the bound scan, grouping key, aggregates and output bindings. On the checkpoint-enabled connection it selects `CHECKPOINT_PARQUET_AGGREGATE`. This DuckDB physical operator uses the native Parquet reader and accumulates a nullable key, a 64-bit count and a nullable signed 128-bit sum. The query executes as one SQL statement in each worker attempt. The optimizer uses the ordinary DuckDB plan on connections without an active checkpoint job. Unsupported checkpoint plans raise an error.

## Build and run

Use a C++ toolchain, CMake, Ninja, SQLite development headers and Python 3.11 or newer on Linux or macOS. Run the commands from the repository root. The native worker links DuckDB and Parquet from this checkout. If the system Python is older, substitute `uv run --no-project --python 3.12 python` for `python3` in the examples.

```sh
cmake -S . -B build/resume -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DDUCKDB_EXPLICIT_VERSION=v2.0.1 -DBUILD_QUERY_CHECKPOINT=ON -DBUILD_UNITTESTS=OFF \
  "-DSTATICALLY_LINK_EXTENSIONS=core_functions parquet"
cmake --build build/resume --target query_checkpoint shell -j4

build/resume/duckdb -c "COPY (SELECT i%127 AS k, i AS v FROM range(4000000) t(i))
  TO '/tmp/checkpoint-input.parquet' (FORMAT parquet, ROW_GROUP_SIZE 4096)"
python3 tools/query_checkpoint/checkpoint.py start /tmp/example-job /tmp/checkpoint-input.parquet --every 8
```

The job directory is the durable job ID. `start` takes a previously unused directory name, ingests a read-only SHA-256-named input copy and creates generation zero. It publishes the job directory with a rename. A crash during ingestion allows a fresh `start` with the original input. Once the directory is published, use `resume`. Workers write typed tab-separated query results to stdout. With a different build directory, set `CHECKPOINT_WORKER` to the absolute worker executable.

Run the following from another terminal while the worker is active. The commands open the job's SQLite file independently of the worker.

```sh
python3 tools/query_checkpoint/checkpoint.py status /tmp/example-job
python3 tools/query_checkpoint/checkpoint.py checkpoint /tmp/example-job
python3 tools/query_checkpoint/checkpoint.py checkpoint /tmp/example-job --pause
python3 tools/query_checkpoint/checkpoint.py resume /tmp/example-job
```

`checkpoint` returns the generation acknowledging the request. A timed-out request stays queued. `--pause` saves at the next row-group boundary and exits before claiming further input. The default periodic interval is eight row groups. An interval of zero saves on requests, graceful termination and completion. A worker receiving `SIGTERM` requests a pause. A worker receiving `SIGKILL` can only recover work it already made durable. If a request races with completion, the final generation satisfies it. Re-running a completed job returns the saved SQL result and reads only Parquet metadata.

## What survives eviction

- The controller hashes the input at ingestion. Each worker checks the job's query, executable fingerprint, input identity, size and modification time. The storage owner must protect the ingested file from modification or replacement. Restoring intentionally avoids a second hash pass over the Parquet data.
- The worker acquires an exclusive kernel file lock for the job. It reads the checkpoint, checks its SHA-256 digest and bounds, rebuilds the group map and initializes the Parquet scan cursor directly. Independent workers can use different scratch directories and different mount points for the job directory.
- Each generation writes the cursor, aggregate payload, checksum, completion flag and pending control acknowledgements in one synchronous SQLite transaction. A kill during the write recovers the preceding generation. A kill after commit recovers the newly committed generation even if the original worker never returned a result.
- The payload uses 33 bytes per distinct key in a fixed little-endian representation. It includes validity bits for both the key and sum. Final publication reuses this representation. Output delivery may be repeated if a client retries after losing its connection.
- The job directory must survive the pod and provide POSIX file locking, SQLite rollback-journal locking, atomic rename and durable synchronization. Mount it on the replacement only once the original writer has released its lock. An unplanned stop can repeat up to one interval of input, including the partially decoded group. With periodic checkpoints disabled, recovery goes back to the last explicit checkpoint or generation zero.

The current operator keeps all keys in memory and rewrites the entire accumulated state at every checkpoint. Both RAM and SQLite's maximum blob size limit cardinality. The worker requires the same executable bytes on resume. Globs, Hive partition paths, mutable inputs, joins, windows, external sorting, spilling and parallel pipelines are outside this proof. Applying this to another physical operator requires a recoverable input position and a serializable representation of all state that affects its remaining output.

## Verify recovery

The tests use a stock DuckDB Python release as an independent result oracle. Compare the complete row set, number of rows and all SQL types. A trace from inside the reader loop records the actual row group after its first chunk was decoded.

```sh
uv run --no-project --python 3.12 --with duckdb==2.0.1 python tools/query_checkpoint/test_recovery.py
uv run --no-project --python 3.12 --with duckdb==2.0.1 python tools/query_checkpoint/benchmark.py --repeats 3
```

The suite exercises a live kill, deterministic mid-group kills, interrupted SQLite transactions, lost acknowledgements, final publication, multiple replacements, concurrent workers, graceful pause, input and build mismatches, state corruption and SQL edge cases. Each attempt gets a new working directory. `DUCKDB_CP_TRACE=1` enables diagnostics on stderr. The test-only `DUCKDB_CP_STOP=mid_group:6` stops the process immediately after consuming its first decoded chunk of group 6. Other injection points are `write:N`, `committed:N`, `final_write:N` and `final_commit:N`, where N is the next row group.

The benchmark reports JSON lines. It checks each result against stock DuckDB, tests the native plan and the resumable plan at several cadences, and kills workers 25%, 50% and 75% through the scan. It reports elapsed time including worker startup, time to first decode, query, restore and checkpoint durations, peak resident memory, cumulative serialized payload bytes, SQLite file size and the work repeated on restart. Serialized bytes exclude filesystem and journal overhead.

### Measured example

On an arm64 macOS host, three runs of the default benchmark used 1,048,576 rows, 64 row groups and 2,049 distinct keys including NULL. Median timings below came from a development machine with other builds running. Query time includes binding, optimization, execution and result materialization. Worker startup includes hashing the executable.

| Plan or checkpoint cadence | Query time | Worker wall time | Snapshots including final | Total serialized state |
| --- | ---: | ---: | ---: | ---: |
| Native DuckDB | 33.4 ms | 372 ms | 0 | 0 B |
| Events and final only | 63.6 ms | 398 ms | 1 | 67,617 B |
| Every 4 groups | 70.7 ms | 399 ms | 16 | 1,081,872 B |
| Every 8 groups | 76.0 ms | 400 ms | 8 | 540,936 B |
| Every 16 groups | 66.6 ms | 364 ms | 4 | 270,468 B |

At cadence 8, kills during groups 16, 32 and 48 each repeated one partially decoded group. Their replacements skipped 16, 32 and 48 full groups respectively. Median launch-to-first-decode times were 329, 314 and 311 ms. The standalone state restoration step took under 1 ms at this cardinality.

## Two-node Kubernetes test

```sh
docker build -t duckdb-query-checkpoint:proof -f tools/query_checkpoint/Dockerfile .
uv run --no-project --python 3.12 --with duckdb==2.0.1 python tools/query_checkpoint/kind_smoke.py
```

The smoke test creates an isolated two-node kind cluster with a temporary kubeconfig, runs the query on one node, force-deletes its pod while group 6 is in flight, and starts the replacement on the other node. It compares every result row and type with stock DuckDB and requires the replacement trace to start at group 4. The local persistent volume exposes the same host directory on both nodes. The script removes its cluster afterward. Pass `--node-image` to use a cached kind node image. If Docker runs in a VM, `--shared-parent` selects a directory mounted at the same absolute path on the host and in the VM.

In a verified Linux ARM64 run with 49,169 input rows, the original pod stopped after its first chunk of group 6. The replacement decoded groups 4 through 12 in order. All 68 output rows and their three SQL types matched the stock result. The process-level suite also passed on macOS and Linux ARM64. Seven upstream aggregation and Parquet regression cases passed 250 assertions on the fork.

For a Karpenter deployment the replacement needs the same worker image and surviving storage with these semantics. A termination notice can trigger `checkpoint --pause`, or Kubernetes can signal the worker directly. Recovery after an abrupt node loss uses the same committed state. AWS CSI recovery, storage fencing after a network partition and Karpenter interruption handling still need live-environment validation.
