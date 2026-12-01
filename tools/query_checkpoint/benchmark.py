"""Measure the cost of checkpoints and replacement workers against the native DuckDB plan."""

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
from contextlib import closing

import duckdb
import checkpoint as cp


def run(worker, job, scratch, expected, *, native=False, stop=None):
    # Keep stdout off the trace pipe. Large result sets must not block progress reporting.
    scratch.mkdir()
    env = {**os.environ, "DUCKDB_CP_TRACE": "1"}
    if stop is not None:
        env["DUCKDB_CP_STOP"] = f"mid_group:{stop}"
    args = [str(worker), str(job)] + (["--native"] if native else [])
    totals = {
        k: []
        for k in (
            "decoded",
            "query_us",
            "native_interval_us",
            "peak_rss_bytes",
            "checkpoint_us",
            "restore_us",
            "snapshot_bytes",
        )
    }
    first_ms = None
    start = time.perf_counter()
    with (scratch / "result").open("w+") as result, subprocess.Popen(
        args, cwd=scratch, env=env, stdout=result, stderr=subprocess.PIPE, text=True
    ) as process:
        trace = []
        for line in process.stderr:
            trace.append(line)
            if line.startswith("STOP "):
                process.kill()
                continue
            parts = line.strip().split()
            if len(parts) == 2 and parts[0] in totals:
                totals[parts[0]].append(int(parts[1]))
                if parts[0] == "decoded" and first_ms is None:
                    first_ms = (time.perf_counter() - start) * 1000
        rc = process.wait(timeout=30)
        elapsed = (time.perf_counter() - start) * 1000
        if rc != (0 if stop is None else -signal.SIGKILL):
            raise RuntimeError("".join(trace))
        if stop is None:
            result.seek(0)
            if sorted(result.read().splitlines()) != expected:
                raise AssertionError("typed SQL result differs from stock DuckDB")
    return {
        "elapsed_ms": round(elapsed, 2),
        "query_ms": round(totals["query_us"][0] / 1000, 3) if totals["query_us"] else None,
        "native_intervals_ms": (
            round(sum(totals["native_interval_us"]) / 1000, 3) if totals["native_interval_us"] else None
        ),
        "peak_rss_bytes": next(iter(totals["peak_rss_bytes"]), None),
        "first_decode_ms": round(first_ms, 2) if first_ms is not None else None,
        "decoded": totals["decoded"],
        "restore_ms": round(sum(totals["restore_us"]) / 1000, 3),
        "checkpoint_ms": round(sum(totals["checkpoint_us"]) / 1000, 3),
        "generations_written": len(totals["snapshot_bytes"]),
        "serialized_bytes": sum(totals["snapshot_bytes"]),
        "state_file_bytes": (job / "state.sqlite").stat().st_size,
    }


def benchmark(worker, rows, group_size, cadences, repeats):
    with tempfile.TemporaryDirectory() as tmp, closing(duckdb.connect()) as con:
        root = Path(tmp)
        source = root / "input.parquet"
        con.execute("SET threads=1")
        con.execute(
            f"""COPY (SELECT CASE WHEN i%13=0 THEN NULL ELSE i%2048 END AS k,
                        CASE WHEN i%11=0 THEN NULL ELSE (i-128)*7 END AS v FROM range({rows}) t(i))
                        TO ? (FORMAT parquet, ROW_GROUP_SIZE {group_size})""",
            [str(source)],
        )
        groups = con.execute("SELECT num_row_groups FROM parquet_file_metadata(?)", [str(source)]).fetchone()[
            0
        ]
        result = con.execute(cp.QUERY, [str(source)])
        typed = ["\t".join(str(col[1]) for col in result.description)]
        typed.extend("\t".join("NULL" if x is None else str(x) for x in row) for row in result.fetchall())
        expected = sorted(typed)
        print(
            json.dumps(
                {
                    "rows": rows,
                    "row_groups": groups,
                    "parquet_bytes": source.stat().st_size,
                    "stock_version": duckdb.__version__,
                }
            ),
            flush=True,
        )
        for rep in range(repeats):
            for mode in ["native", *cadences]:
                for percent in ([0] if mode == "native" else [0, 25, 50, 75]):
                    job = root / f"job-{rep}-{mode}-{percent}"
                    cp.create(job, source, worker, 0 if mode == "native" else mode)
                    report = {"repeat": rep, "cadence": mode, "kill_percent": percent}
                    redo = 0
                    if percent:
                        stop = min(groups - 1, groups * percent // 100)
                        first = run(worker, job, root / (job.name + "-a"), expected, stop=stop)
                        with closing(cp.connect(job)) as db:
                            cursor = cp.status(db)["next_row_group"]
                        if first.pop("decoded") != list(range(stop + 1)):
                            raise AssertionError("unexpected preemption point")
                        redo = stop + 1 - cursor
                        report.update(killed_at_group=stop, saved_groups=cursor, killed_worker=first)
                    else:
                        cursor = 0
                    final = run(worker, job, root / (job.name + "-b"), expected, native=mode == "native")
                    scanned = final.pop("decoded")
                    if mode != "native" and scanned != list(range(cursor, groups)):
                        raise AssertionError("replacement decoded checkpointed input")
                    report.update(final_worker=final, replayed_groups=redo)
                    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", type=Path, default=cp.WORKER)
    parser.add_argument("--rows", type=int, default=1048576)
    parser.add_argument("--row-group-size", type=int, default=16384)
    parser.add_argument("--cadences", nargs="+", type=int, default=[0, 4, 8, 16])
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    benchmark(args.worker.resolve(), args.rows, args.row_group_size, args.cadences, args.repeats)
