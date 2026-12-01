"""Measure a worker's SIGTERM-to-checkpoint time on a chosen job volume."""

import argparse
from contextlib import closing
import json
import math
import multiprocessing
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

import checkpoint as cp


ROW_GROUP_SIZE = 16_384


def pause(worker, job, keys, *, shutdown_only=False, row_group_size=ROW_GROUP_SIZE):
    groups = keys // row_group_size
    expected_saves = 1 if shutdown_only else 2
    # Signal in the penultimate group, after every key has entered the aggregate.
    target = 2 * groups - 2
    env = {**os.environ, "DUCKDB_CP_TRACE": "1", "DUCKDB_CP_STOP": f"mid_group:{target}"}
    snapshots = []
    sizes = []
    start = committed = durable = peak_rss = None
    with subprocess.Popen(
        [str(worker), str(job)], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, env=env
    ) as proc:
        try:
            for line in proc.stderr:
                fields = line.split()
                if fields == ["STOP", "mid_group", str(target)]:
                    _, status = os.waitpid(proc.pid, os.WUNTRACED)
                    if not os.WIFSTOPPED(status):
                        raise RuntimeError("worker exited before the signal")
                    start = time.monotonic()
                    proc.send_signal(signal.SIGTERM)
                    proc.send_signal(signal.SIGCONT)
                elif fields == ["checkpoint", str(target + 1)]:
                    committed = time.monotonic()
                elif fields == ["pause_durable", str(target + 1)]:
                    durable = time.monotonic()
                elif fields[0] == "checkpoint_us":
                    snapshots.append(int(fields[1]) / 1e6)
                elif fields[0] == "snapshot_bytes":
                    sizes.append(int(fields[1]))
                elif fields[0] == "peak_rss_bytes":
                    peak_rss = int(fields[1])
                elif fields[0] not in {
                    "decoded",
                    "checkpoint",
                    "pause_durable",
                    "restore_us",
                    "restored",
                    "query_us",
                    "native_interval_us",
                }:
                    raise RuntimeError(line.strip())
            rc = proc.wait()
            exited = time.monotonic()
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    with closing(cp.connect(job)) as db:
        status = cp.status(db)
    if (
        rc
        or start is None
        or committed is None
        or durable is None
        or peak_rss is None
        or len(snapshots) != expected_saves
        or sizes != [33 * keys] * expected_saves
        or status["status"] != "paused"
        or status["generation"] != expected_saves
        or status["next_row_group"] != target + 1
        or status["state_bytes"] != sizes[-1]
    ):
        raise RuntimeError(f"invalid pause result: rc={rc}, sizes={sizes}, status={status}")
    return {
        "keys": keys,
        "payload_bytes": sizes[-1],
        "first_save_s": snapshots[0],
        "replacement_save_s": None if shutdown_only else snapshots[1],
        "signal_to_commit_s": round(committed - start, 6),
        "signal_to_durable_pause_s": round(durable - start, 6),
        "signal_to_exit_s": round(exited - start, 6),
        "peak_worker_rss_bytes": peak_rss,
    }


def make_fixture(source, keys, lake=False, row_group_size=ROW_GROUP_SIZE):
    import duckdb

    # A coprime multiplier visits each key exactly once per pass, out of key order.
    step = 104_729
    while math.gcd(step, keys) != 1:
        step += 1
    with closing(duckdb.connect()) as con:
        con.execute("SET threads=1")
        data = f"SELECT ((i % {keys}) * {step}) % {keys} AS k, i AS v FROM range({2 * keys}) t(i)"
        if lake:
            catalog = str(source).replace("'", "''")
            con.execute(f"ATTACH 'ducklake:{catalog}' AS lake (DATA_INLINING_ROW_LIMIT 0)")
            con.execute("CREATE TABLE lake.facts(k BIGINT, v BIGINT)")
            con.execute(f"CALL lake.set_option('parquet_row_group_size','{row_group_size}',table_name=>'facts')")
            con.execute("CALL lake.set_option('target_file_size','2GB',table_name=>'facts')")
            con.execute("INSERT INTO lake.facts " + data)
        else:
            con.execute(f"COPY ({data}) TO ? (FORMAT parquet, ROW_GROUP_SIZE {row_group_size})", [str(source)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", type=Path, default=cp.WORKER)
    parser.add_argument("--directory", type=Path, help="existing directory on the volume being measured")
    parser.add_argument("--keys", type=int, nargs="+", default=[2**20, 2**22, 2**23])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--ducklake", action="store_true", help="measure a pinned DuckLake table")
    parser.add_argument(
        "--shutdown-only", action="store_true", help="measure the first save with periodic saves disabled"
    )
    parser.add_argument("--row-group-size", type=int, default=ROW_GROUP_SIZE)
    args = parser.parse_args()
    if args.row_group_size < 2048 or args.row_group_size % 2048:
        parser.error("row-group size must be a positive multiple of 2048")
    if args.repeats < 1 or any(n < 2 * args.row_group_size or n % args.row_group_size for n in args.keys):
        parser.error(
            f"use positive repeats and key counts that are multiples of {args.row_group_size}, at least twice that size"
        )
    worker = args.worker.resolve()
    with tempfile.TemporaryDirectory(dir=args.directory) as tmp:
        root = Path(tmp).resolve()
        for keys in args.keys:
            source = root / (f"lake-{keys}.ducklake" if args.ducklake else "source.parquet")
            # Release the fixture generator's memory before running the constrained worker.
            generator = multiprocessing.get_context("spawn").Process(
                target=make_fixture, args=(source, keys, args.ducklake, args.row_group_size)
            )
            generator.start()
            generator.join()
            if generator.exitcode:
                raise RuntimeError(f"fixture generator exited with code {generator.exitcode}")
            for repeat in range(args.repeats):
                with tempfile.TemporaryDirectory(dir=root) as directory:
                    job = Path(directory) / "job"
                    prepare_started = time.monotonic()
                    cadence = 0 if args.shutdown_only else keys // args.row_group_size
                    if args.ducklake:
                        cp.create_lake(job, source, "main", "facts", worker, cadence)
                    else:
                        cp.create(job, source, worker, cadence)
                    prepare_seconds = time.monotonic() - prepare_started
                    files = (job / "objects").iterdir() if args.ducklake else job.glob("*.parquet")
                    input_bytes = sum(path.stat().st_size for path in files)
                    print(
                        json.dumps(
                            {
                                "repeat": repeat + 1,
                                "cadence": cadence,
                                "row_group_size": args.row_group_size,
                                "prepare_seconds": round(prepare_seconds, 3),
                                "private_input_bytes": input_bytes,
                                **pause(
                                    worker,
                                    job,
                                    keys,
                                    shutdown_only=args.shutdown_only,
                                    row_group_size=args.row_group_size,
                                ),
                            }
                        ),
                        flush=True,
                    )
            source.unlink()


if __name__ == "__main__":
    main()
