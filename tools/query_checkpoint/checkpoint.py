#!/usr/bin/env python3
"""Control one resumable DuckDB query per job directory (Python 3.11+)."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import tempfile
import sqlite3
import subprocess
import sys
import time
from contextlib import closing

WORKER = Path(
    os.environ.get("CHECKPOINT_WORKER")
    or Path(__file__).resolve().parents[2] / "build/resume/query_checkpoint"
)
QUERY = "SELECT k, count(*), sum(v) FROM read_parquet(?) GROUP BY k"
SCHEMA = """
CREATE TABLE job(id INTEGER PRIMARY KEY CHECK(id=1), input_hash TEXT NOT NULL,
 bytes INTEGER NOT NULL, mtime_ns INTEGER NOT NULL, sql TEXT NOT NULL,
 identity TEXT NOT NULL, cadence INTEGER NOT NULL CHECK(cadence>=0), build TEXT NOT NULL);
CREATE TABLE progress(id INTEGER PRIMARY KEY CHECK(id=1), generation INTEGER NOT NULL,
 cursor INTEGER NOT NULL, status TEXT NOT NULL, payload BLOB NOT NULL, checksum TEXT NOT NULL);
CREATE TABLE requests(id INTEGER PRIMARY KEY, pause INTEGER NOT NULL, acknowledged INTEGER);
"""


def digest(data):
    return hashlib.sha256(data).hexdigest()


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def create(job, source, worker, cadence=8, query=QUERY, *, lake=None):
    if cadence < 0:
        raise ValueError("cadence must be zero or greater")
    with worker.open("rb") as binary:
        build = hashlib.file_digest(binary, "sha256").hexdigest()
    if os.path.lexists(job):
        raise FileExistsError(f"job already exists: {job}")
    with tempfile.TemporaryDirectory(dir=job.parent, prefix=f".{job.name}.ingest-") as staging:
        stage = Path(staging)
        if lake is None:
            input_hash, size, mtime = ingest(stage, source)
        else:
            copied = stage / "snapshot.ducklake"
            source.rename(copied)
            with copied.open("rb") as stream:
                os.fchmod(stream.fileno(), 0o444)
                os.fsync(stream.fileno())
                lake = (*lake, hashlib.file_digest(stream, "sha256").hexdigest())
            spec = b"".join(str(len(b)).encode() + b":" + b for b in (str(x).encode() for x in lake))
            input_hash, size, mtime = digest(spec), len(spec), 0
        identity = digest(f"qcp/1\n{build}\n{input_hash}\n{size}\n{mtime}\n{query}".encode())
        with closing(sqlite3.connect(stage / "state.sqlite")) as db, db:
            db.executescript(SCHEMA)
            db.execute(
                "INSERT INTO job VALUES(1,?,?,?,?,?,?,?)",
                (input_hash, size, mtime, query, identity, cadence, build),
            )
            if lake:
                db.execute(
                    "CREATE TABLE lake_source(catalog TEXT, schema_name TEXT, table_name TEXT, version INTEGER, table_uuid TEXT, revision TEXT, metadata_hash TEXT, layout TEXT)"
                )
                db.execute("INSERT INTO lake_source VALUES(?,?,?,?,?,?,?,NULL)", lake)
            checksum = digest(f"{identity}\n0/0/0\n".encode())
            db.execute("INSERT INTO progress VALUES(1,0,0,'running',?,?)", (b"", checksum))
        sync_dir(stage)
        stage.rename(job)
        sync_dir(job.parent)


def ingest(stage, source):
    tmp = stage / "ingesting"
    h = hashlib.sha256()
    with source.open("rb") as src, tmp.open("xb") as dst:
        while block := src.read(1024 * 1024):
            dst.write(block)
            h.update(block)
        dst.flush()
        os.fchmod(dst.fileno(), 0o444)
        os.fsync(dst.fileno())
    data = stage / (h.hexdigest() + ".parquet")
    tmp.rename(data)
    st = data.stat()
    return h.hexdigest(), st.st_size, st.st_mtime_ns


def create_lake(job, catalog, schema, table, worker, cadence=8, snapshot=None):
    catalog = catalog.resolve(strict=True)

    def identifier(name):
        return '"' + name.replace('"', '""') + '"'

    query = f"SELECT k, count(*), sum(v) FROM lake.{identifier(schema)}.{identifier(table)} GROUP BY k"
    with tempfile.TemporaryDirectory(dir=job.parent, prefix=f".{job.name}.pin-") as tmp:
        copied = Path(tmp).resolve() / "metadata.duckdb"
        pin = subprocess.run(
            [
                str(worker),
                "--pin-lake",
                str(catalog),
                schema,
                table,
                "latest" if snapshot is None else str(snapshot),
                str(copied),
            ],
            text=True,
            stdout=subprocess.PIPE,
            check=True,
        )
        version, uuid, revision = pin.stdout.strip().splitlines()
        create(
            job,
            copied,
            worker,
            cadence,
            query,
            lake=(str(catalog), schema, table, int(version), uuid, revision),
        )


def connect(job):
    return sqlite3.connect((job / "state.sqlite").resolve().as_uri() + "?mode=rw", uri=True, timeout=10)


def status(db):
    row = db.execute("SELECT generation,cursor,status,length(payload) FROM progress WHERE id=1").fetchone()
    result = dict(zip(("generation", "next_row_group", "status", "state_bytes"), row, strict=True))
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='lake_source'").fetchone():
        result["next_file"], result["next_row_group"] = divmod(row[1], 1 << 32)
        result["snapshot"] = db.execute("SELECT version FROM lake_source").fetchone()[0]
    return result


def request(job, pause, timeout):
    with closing(connect(job)) as db:
        with db:
            db.execute("BEGIN IMMEDIATE")
            current = status(db)
            if current["status"] in ("complete", "paused"):
                return current
            token = db.execute("INSERT INTO requests(pause) VALUES(?)", (int(pause),)).lastrowid
        deadline = time.monotonic() + timeout
        while True:
            (ack,) = db.execute("SELECT acknowledged FROM requests WHERE id=?", (token,)).fetchone()
            if ack is not None:
                return {"request": token, "acknowledged_generation": ack}
            if time.monotonic() >= deadline:
                raise TimeoutError(f"request {token} remains queued for the next worker safe point")
            time.sleep(0.02)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", type=Path, default=WORKER)
    commands = parser.add_subparsers(dest="action", required=True)
    start = commands.add_parser("start", help="ingest an immutable copy and run the query in this process")
    start.add_argument("job", type=Path)
    start.add_argument("input", type=Path)
    start.add_argument(
        "--every", type=int, default=8, help="periodic interval in row groups, 0 for events only"
    )
    lake = commands.add_parser(
        "start-ducklake", help="pin a local DuckLake table and run the resumable aggregation"
    )
    lake.add_argument("job", type=Path)
    lake.add_argument("catalog", type=Path)
    lake.add_argument("table")
    lake.add_argument("--schema", default="main")
    lake.add_argument("--snapshot", type=int)
    lake.add_argument("--every", type=int, default=8)
    for name in ("resume", "checkpoint", "status"):
        sub = commands.add_parser(name)
        sub.add_argument("job", type=Path)
        if name == "checkpoint":
            sub.add_argument("--pause", action="store_true")
            sub.add_argument("--timeout", type=float, default=60)
    args = parser.parse_args()
    job = args.job.resolve()
    worker = args.worker.resolve()
    if args.action == "start":
        create(job, args.input, worker, args.every)
    if args.action == "start-ducklake":
        create_lake(job, args.catalog, args.schema, args.table, worker, args.every, args.snapshot)
    if args.action in ("start", "start-ducklake", "resume"):
        os.execv(worker, [str(worker), str(job)])
    if args.action == "checkpoint":
        print(json.dumps(request(job, args.pause, args.timeout)))
    else:
        with closing(connect(job)) as db:
            print(json.dumps(status(db)))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, sqlite3.Error, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
