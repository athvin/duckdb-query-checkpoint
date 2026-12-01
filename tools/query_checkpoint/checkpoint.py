#!/usr/bin/env python3
"""Control one resumable DuckDB query per job directory (Python 3.11+)."""
import argparse
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import shutil
import tempfile
import sqlite3
import subprocess
import sys
import uuid as uuid_module
import time
from contextlib import closing, contextmanager

WORKER = Path(
    os.environ.get("CHECKPOINT_WORKER") or Path(__file__).resolve().parents[2] / "build/resume/query_checkpoint"
)
QUERY = "SELECT k, count(*), sum(v) FROM read_parquet(?) GROUP BY k"
DEFAULT_CADENCE = 0
SCHEMA = """
CREATE TABLE job(id INTEGER PRIMARY KEY CHECK(id=1), input_hash TEXT NOT NULL,
 bytes INTEGER NOT NULL, mtime_ns INTEGER NOT NULL, sql TEXT NOT NULL,
 identity TEXT NOT NULL, cadence INTEGER NOT NULL CHECK(cadence>=0), build TEXT NOT NULL);
CREATE TABLE progress(id INTEGER PRIMARY KEY CHECK(id=1), generation INTEGER NOT NULL,
 cursor INTEGER NOT NULL, status TEXT NOT NULL, payload BLOB NOT NULL, checksum TEXT NOT NULL);
CREATE TABLE query_completion(id INTEGER PRIMARY KEY CHECK(id=1), cursor INTEGER NOT NULL, checksum TEXT NOT NULL);
CREATE TABLE attempts(id INTEGER PRIMARY KEY, cursor INTEGER, repeats INTEGER NOT NULL, paused INTEGER NOT NULL);
INSERT INTO attempts VALUES(1,NULL,0,0);
CREATE VIEW checkpoint_progress AS
SELECT p.id,p.generation,p.cursor,
       CASE WHEN a.paused AND p.status='running' THEN 'paused' ELSE p.status END AS status,
       p.payload,p.checksum FROM progress p JOIN attempts a USING(id);
CREATE TABLE control_ack(through_id INTEGER PRIMARY KEY, generation INTEGER NOT NULL);
CREATE TABLE requests(id INTEGER PRIMARY KEY, pause INTEGER NOT NULL, acknowledged INTEGER);
CREATE TRIGGER use_control_queue BEFORE INSERT ON requests BEGIN
 SELECT RAISE(ABORT, 'use the checkpoint command to notify the worker'); END;
"""


def digest(data):
    return hashlib.sha256(data).hexdigest()


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def runner_lock(job, inherited=None):
    path = job.parent / f".{job.name}.runner.lock"
    lock = path.open("ab") if inherited is None else os.fdopen(os.dup(inherited), "ab")
    with lock:
        if not os.path.samestat(os.fstat(lock.fileno()), path.stat()):
            raise ValueError("inherited lock belongs to a different job")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield lock


@contextmanager
def preparation_workspace(job):
    # Called under the job's runner lock. Only reclaim a workspace we created.
    directory = job.parent / f".{job.name}.preparation"
    if directory.is_symlink():
        raise ValueError("preparation workspace must be a directory")
    marker = directory / "owner"
    owner = f"DuckDB query checkpoint v1\n{job.name}\n"
    if not directory.exists():
        with tempfile.TemporaryDirectory(dir=job.parent, prefix=f".{job.name}.initialize-") as temporary:
            initial = Path(temporary)
            with (initial / "owner").open("x") as record:
                record.write(owner)
                record.flush()
                os.fsync(record.fileno())
            sync_dir(initial)
            initial.rename(directory)
            sync_dir(job.parent)
    if marker.is_symlink() or not marker.is_file() or marker.read_text() != owner:
        raise ValueError("unrecognized preparation workspace")
    work = directory / "work"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir()
    try:
        yield work
    finally:
        shutil.rmtree(work)


def create(job, source, worker, cadence=DEFAULT_CADENCE, query=QUERY, *, lake=None, submission=None, scratch=None):
    if cadence < 0:
        raise ValueError("cadence must be zero or greater")
    with worker.open("rb") as binary:
        build = hashlib.file_digest(binary, "sha256").hexdigest()
    if os.path.lexists(job):
        raise FileExistsError(f"job already exists: {job}")
    with tempfile.TemporaryDirectory(dir=scratch or job.parent, prefix=f".{job.name}.ingest-") as staging:
        stage = Path(staging)
        if lake is None:
            input_hash, size, mtime = ingest(stage, source)
        else:
            copied = stage / "snapshot.ducklake"
            objects = source.parent / "objects"
            objects.rename(stage / "objects")
            for obj in (stage / "objects").iterdir():
                with obj.open("rb") as f:
                    os.fchmod(f.fileno(), 0o444)
                    os.fsync(f.fileno())
            sync_dir(stage / "objects")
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
                db.execute("CREATE TABLE submission(sha256 TEXT NOT NULL)")
                db.execute("INSERT INTO submission VALUES(?)", (submission,))
                db.execute(
                    "CREATE TABLE lake_source(catalog TEXT, schema_name TEXT, table_name TEXT, version INTEGER, table_uuid TEXT, revision TEXT, metadata_hash TEXT, layout TEXT)"
                )
                db.execute("INSERT INTO lake_source VALUES(?,?,?,?,?,?,?,NULL)", lake)
            checksum = digest(f"{identity}\n0/0/0\n".encode())
            db.execute("INSERT INTO progress VALUES(1,0,0,'running',?,?)", (b"", checksum))
        with closing(sqlite3.connect(stage / "control.sqlite")) as queue, queue:
            pause_check = " CHECK(pause=1)" if cadence == 0 else ""
            queue.execute(
                f"CREATE TABLE pending(id INTEGER PRIMARY KEY AUTOINCREMENT,pause INTEGER NOT NULL{pause_check})"
            )
        with (stage / "control.notify").open("xb") as notice:
            notice.write(b"\0")
            notice.flush()
            os.fsync(notice.fileno())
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


def create_lake(
    job,
    catalog,
    schema,
    table,
    worker,
    cadence=DEFAULT_CADENCE,
    snapshot=None,
    *,
    origin=None,
    expected=None,
    identify=False,
    scratch=None,
):
    catalog = catalog.resolve(strict=True)

    query = f"SELECT k, count(*), sum(v) FROM lake.{identifier(schema)}.{identifier(table)} GROUP BY k"
    with tempfile.TemporaryDirectory(dir=scratch or job.parent, prefix=f".{job.name}.pin-") as tmp:
        copied = Path(tmp).resolve() / "metadata.duckdb"
        source = catalog
        if expected is not None or identify:
            # Take DuckDB's POSIX shared file lock before copying the base file.
            # A live writer must export through its own connection.
            source = Path(tmp) / "submitted.duckdb"
            with catalog.open("rb") as original, source.open("xb") as export:
                try:
                    fcntl.lockf(original, fcntl.LOCK_SH | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise ValueError("catalog has a writer; submit through prepare_ducklake") from exc
                for suffix in (".wal", ".wal.checkpoint"):
                    wal = Path(str(catalog) + suffix)
                    if wal.exists() and wal.stat().st_size:
                        raise ValueError("catalog has a WAL; recover and close it or submit from the writer")
                shutil.copyfileobj(original, export, 1024 * 1024)
        pin = subprocess.run(
            [
                str(worker),
                "--pin-lake",
                str(source),
                schema,
                table,
                "latest" if snapshot is None else str(snapshot),
                str(copied),
                str(job.resolve()),
            ],
            text=True,
            stdout=subprocess.PIPE,
            check=True,
        )
        version, uuid, revision, objects_hash = pin.stdout.strip().splitlines()
        submission = digest(
            json.dumps(
                [file_digest(source), schema, table, int(version), uuid, objects_hash], separators=(",", ":")
            ).encode()
        )
        if expected is not None and submission != expected:
            raise ValueError("submitted DuckLake snapshot or object checksum mismatch")
        if identify:
            return submission
        create(
            job,
            copied,
            worker,
            cadence,
            query,
            submission=submission,
            scratch=scratch,
            lake=(str(origin or catalog), schema, table, int(version), uuid, revision),
        )


def file_digest(path):
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def identifier(value):
    return '"' + value.replace('"', '""') + '"'


def admit_query(sql, lake, schema, table):
    # Admit only syntax whose table and aggregates we can prove identical to the worker's plan.
    def name(value):
        forms = [re.escape(identifier(value))]
        if re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", value):
            forms.append(re.escape(value))
        return "(?:" + "|".join(forms) + ")"

    prefix = name(lake) + r"\s*\.\s*"
    middle = name(schema) + r"\s*\.\s*"
    if schema.lower() == "main":
        middle = "(?:" + middle + ")?"
    pattern = (
        r"\s*select\s+"
        + name("k")
        + r"\s*,\s*count\s*\(\s*\*\s*\)\s*,\s*sum\s*\(\s*"
        + name("v")
        + r"\s*\)\s+from\s+"
        + prefix
        + middle
        + name(table)
        + r"\s+group\s+by\s+"
        + name("k")
        + r"\s*;?\s*"
    )
    if not re.fullmatch(pattern, sql, re.IGNORECASE | re.ASCII):
        raise ValueError(
            "unsupported resumable SQL: expected SELECT k,count(*),sum(v) FROM catalog.schema.table GROUP BY k"
        )


def prepare_ducklake(
    connection, job, table, *, sql, lake="lake", schema="main", snapshot=None, worker=WORKER, cadence=None
):
    """Submit from the warehouse process that owns the writable catalog. Returns a pinned snapshot ID."""
    admit_query(sql, lake, schema, table)
    if cadence is not None and cadence < 0:
        raise ValueError("cadence must be zero or greater")
    job = Path(job).resolve()
    intent_path = job.parent / f".{job.name}.submission.json"
    with runner_lock(job), preparation_workspace(job) as scratch, closing(connection.cursor()) as con:
        intent = json.loads(intent_path.read_text()) if intent_path.is_file() else None
        if cadence is None:
            cadence = intent["cadence"] if intent else DEFAULT_CADENCE
        if snapshot is None and intent:
            snapshot = intent["version"]
        with tempfile.TemporaryDirectory(dir=scratch, prefix=f".{job.name}.export-") as tmp:
            alias = identifier("qcp_" + uuid_module.uuid4().hex)
            export = Path(tmp) / "export.duckdb"
            con.execute("ATTACH ? AS " + alias, [str(export)])
            try:
                con.execute("BEGIN")
                try:
                    catalog_path = con.execute(
                        "SELECT path FROM duckdb_databases() WHERE database_name=?", [lake]
                    ).fetchone()
                    kind, root = con.execute(
                        "SELECT catalog_type,data_path FROM ducklake_settings(?)", [lake]
                    ).fetchone()
                    if kind != "duckdb" or not catalog_path:
                        raise ValueError("writer submission requires a DuckDB-backed DuckLake catalog")
                    origin = Path(catalog_path[0]).resolve()
                    if snapshot is None:
                        snapshot = con.execute("FROM ducklake_current_snapshot(?)", [lake]).fetchone()[0]
                    metadata = identifier("__ducklake_metadata_" + lake)
                    qualified = ".".join(identifier(n) for n in (lake, schema, table))
                    result = con.execute(
                        "SELECT k,v FROM " + qualified + " AT (VERSION => " + str(int(snapshot)) + ") LIMIT 0"
                    )
                    if [str(column[1]) for column in result.description] != ["BIGINT", "BIGINT"]:
                        raise ValueError("unsupported resumable input: k and v must be BIGINT")
                    row = con.execute(
                        f"""SELECT t.table_uuid::VARCHAR FROM {metadata}.main.ducklake_table t
                             JOIN {metadata}.main.ducklake_schema s USING(schema_id)
                             WHERE lower(t.table_name)=lower($1) AND lower(s.schema_name)=lower($2)
                               AND s.parent_schema_id IS NULL AND s.begin_snapshot <= $3
                               AND coalesce(s.end_snapshot > $3,true) AND t.begin_snapshot <= $3
                               AND coalesce(t.end_snapshot > $3,true)""",
                        [table, schema, snapshot],
                    ).fetchone()
                    if not row:
                        raise ValueError("DuckLake snapshot or table is unavailable")
                    binding = dict(
                        catalog=str(origin),
                        schema=schema,
                        table=table,
                        version=snapshot,
                        table_uuid=row[0],
                        cadence=cadence,
                    )
                    if intent and binding != intent:
                        raise ValueError("warehouse job ID already belongs to a different DuckLake submission")
                    if not intent:
                        if job.exists():
                            raise FileExistsError(f"job already exists: {job}")
                        staged_intent = Path(tmp) / "submission.json"
                        with staged_intent.open("x") as record:
                            json.dump(binding, record)
                            record.flush()
                            os.fsync(record.fileno())
                        staged_intent.replace(intent_path)
                        sync_dir(job.parent)
                    if not job.exists():
                        con.execute("COPY FROM DATABASE " + metadata + " TO " + alias)
                        con.execute(
                            "UPDATE "
                            + alias
                            + ".main.ducklake_metadata SET value=? WHERE key='data_path' AND scope IS NULL",
                            [str(Path(root).resolve()) if "://" not in root else root],
                        )
                    con.execute("COMMIT")
                except BaseException:
                    con.execute("ROLLBACK")
                    raise
            finally:
                con.execute("DETACH " + alias)
            if job.exists():
                with closing(connect(job)) as state:
                    pinned = state.execute(
                        "SELECT catalog,schema_name,table_name,version,table_uuid,cadence FROM lake_source CROSS JOIN job"
                    ).fetchone()
                if pinned != (str(origin), schema, table, snapshot, row[0], cadence):
                    raise ValueError("existing job differs from warehouse submission")
            else:
                create_lake(
                    job,
                    export,
                    schema,
                    table,
                    Path(worker).resolve(),
                    cadence,
                    snapshot,
                    origin=origin,
                    scratch=scratch,
                )
    return snapshot


def connect(job):
    return sqlite3.connect((job / "state.sqlite").resolve().as_uri() + "?mode=rw", uri=True, timeout=10)


def status(db):
    view = db.execute("SELECT 1 FROM sqlite_master WHERE name='checkpoint_progress'").fetchone()
    relation = "checkpoint_progress" if view else "progress"
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='query_completion'").fetchone():
        row = db.execute(
            f"SELECT p.generation,p.cursor,CASE WHEN c.id IS NULL THEN p.status ELSE 'complete' END,"
            f"length(p.payload),c.cursor FROM {relation} p LEFT JOIN query_completion c "
            "ON c.id=p.id AND c.checksum=p.checksum WHERE p.id=1"
        ).fetchone()
    else:
        row = db.execute(f"SELECT generation,cursor,status,length(payload),NULL FROM {relation} WHERE id=1").fetchone()
    result = dict(zip(("generation", "next_row_group", "status", "state_bytes"), row[:4], strict=True))
    if row[4] is not None:
        result["completed_cursor"] = row[4]
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='lake_source'").fetchone():
        result["next_file"], result["next_row_group"] = divmod(row[1], 1 << 32)
        result["snapshot"] = db.execute("SELECT version FROM lake_source").fetchone()[0]
    return result


@contextmanager
def notify_worker(job):
    try:
        notice = (job / "control.notify").open("r+b", buffering=0)
    except FileNotFoundError:
        yield  # Older jobs poll their SQLite queues directly.
        return
    with notice:
        fcntl.flock(notice, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Set the hint before the commit so a requester killed just after committing cannot lose the wakeup.
        if notice.write(b"\x01") != 1:
            raise OSError("could not notify checkpoint worker")
        yield


def request(job, pause, timeout):
    deadline = time.monotonic() + timeout
    if not math.isfinite(timeout) or timeout < 0:
        raise ValueError("timeout must be finite and nonnegative")
    with closing(connect(job)) as db:
        db.execute("PRAGMA busy_timeout=0")
        separate = (job / "control.sqlite").is_file()
        token = None
        while True:
            try:
                if token is None and separate:
                    # Enqueue before touching the potentially locked checkpoint database.
                    uri = (job / "control.sqlite").resolve().as_uri() + "?mode=rw"
                    with notify_worker(job), closing(sqlite3.connect(uri, uri=True, timeout=0)) as queue, queue:
                        try:
                            inserted = queue.execute("INSERT INTO pending(pause) VALUES(?)", (int(pause),)).lastrowid
                        except sqlite3.IntegrityError as error:
                            if not pause and error.sqlite_errorcode == sqlite3.SQLITE_CONSTRAINT_CHECK:
                                raise ValueError("this job checkpoints on shutdown; use checkpoint --pause") from error
                            raise
                    token = inserted
                if token is None:
                    if db.execute("SELECT 1 FROM sqlite_master WHERE name='control_ack'").fetchone():
                        raise ValueError("checkpoint control queue is missing")
                    with db:
                        db.execute("BEGIN IMMEDIATE")
                        current = status(db)
                        if current["status"] in ("paused", "complete"):
                            return current
                        inserted = db.execute("INSERT INTO requests(pause) VALUES(?)", (int(pause),)).lastrowid
                    token = inserted
                if separate:
                    row = db.execute(
                        "SELECT generation FROM control_ack WHERE through_id>=? ORDER BY through_id LIMIT 1",
                        (token,),
                    ).fetchone()
                else:
                    row = db.execute("SELECT acknowledged FROM requests WHERE id=?", (token,)).fetchone()
                if row and row[0] is not None:
                    return {"request": token, "acknowledged_generation": row[0]}
                current = status(db)
                if current["status"] in ("paused", "complete"):
                    if separate:
                        with closing(sqlite3.connect(uri, uri=True, timeout=0)) as queue, queue:
                            queue.execute("DELETE FROM pending WHERE id=?", (token,))
                    return current
            except sqlite3.OperationalError as err:
                if getattr(err, "sqlite_errorcode", 0) & 255 not in (
                    sqlite3.SQLITE_BUSY,
                    sqlite3.SQLITE_LOCKED,
                ):
                    raise
            except BlockingIOError:
                pass  # Another sender or the worker is inspecting the notification.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"request {token} remains queued" if token else "timed out before request could be queued"
                )
            time.sleep(min(0.02, remaining))


def run_lake(job, args, worker):
    """One controller attempt. Publish one result file on the job volume."""
    child = None
    terminating = False
    preparing = False

    forced_retry = False
    if not math.isfinite(args.pause_budget) or args.pause_budget < 0:
        raise ValueError("pause budget must be finite and nonnegative")

    def expire(signum, frame):
        nonlocal forced_retry
        forced_retry = True
        if child is not None:
            if preparing:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            else:
                child.kill()

    def terminate(signum, frame):
        nonlocal terminating
        if terminating:
            return
        terminating = True
        if preparing:
            expire(signum, frame)
            return
        if child is not None:
            child.send_signal(signal.SIGTERM)
        if args.pause_budget == 0:
            expire(signum, frame)
        else:
            signal.setitimer(signal.ITIMER_REAL, args.pause_budget)

    signal.signal(signal.SIGALRM, expire)
    signal.signal(signal.SIGTERM, terminate)
    catalog = args.catalog.resolve()
    if args.sql is not None:
        admit_query(args.sql, "lake", args.schema, args.table)
    with runner_lock(job) as lock:
        if job.exists() and (job.parent / f".{job.name}.preparation" / "work").exists():
            with preparation_workspace(job):
                pass  # The previous preparer died after publishing the job directory.
        if not job.exists():
            if (job.parent / f".{job.name}.submission.json").exists():
                raise ValueError("warehouse preparation is incomplete; retry prepare_ducklake before starting this Job")
            if not args.submission_sha256:
                raise ValueError(
                    "unprepared job: submit through prepare_ducklake or supply --submission-sha256 from identify-ducklake"
                )
            # Cold pinning has no resumable query state. Cancel the entire copy process
            # group on eviction, then verify the original fingerprint on its next attempt.
            preparing = True
            with subprocess.Popen(
                [
                    sys.executable,
                    __file__,
                    "--worker",
                    str(worker),
                    "prepare-ducklake",
                    "--runner-lock-fd",
                    str(lock.fileno()),
                    str(job),
                    str(catalog),
                    args.table,
                    "--schema",
                    args.schema,
                    "--every",
                    str(DEFAULT_CADENCE if args.every is None else args.every),
                    "--snapshot",
                    str(args.snapshot),
                    "--submission-sha256",
                    args.submission_sha256,
                ],
                start_new_session=True,
                pass_fds=(lock.fileno(),),
            ) as child:
                if terminating:
                    expire(None, None)
                code = child.wait()
            child = None
            preparing = False
            if terminating:
                return 75
            if code:
                return code if code > 0 else 128 - code
        sync_dir(job.parent)
        with closing(connect(job)) as db:
            source = db.execute(
                "SELECT catalog,schema_name,table_name,version,cadence FROM lake_source CROSS JOIN job"
            ).fetchone()
            if not source or source[:4] != (str(catalog), args.schema, args.table, args.snapshot):
                raise ValueError("existing job belongs to a different DuckLake submission")
            if args.every is not None and source[4] != args.every:
                raise ValueError("existing job belongs to a different DuckLake submission")
            if args.submission_sha256 is not None:
                row = db.execute("SELECT sha256 FROM submission").fetchone()
                if row != (args.submission_sha256,):
                    raise ValueError("different DuckLake submission fingerprint")
            result = job / "result.tsv"
            db.execute(
                "CREATE TABLE IF NOT EXISTS result_receipt(id INTEGER PRIMARY KEY CHECK(id=1), state_checksum TEXT, size INTEGER, sha256 TEXT)"
            )
            receipt = db.execute(
                "SELECT size, sha256 FROM result_receipt JOIN progress USING(id) WHERE state_checksum=progress.checksum"
            ).fetchone()
            if (
                receipt
                and status(db)["status"] == "complete"
                and result.is_file()
                and result.stat().st_size == receipt[0]
                and file_digest(result) == receipt[1]
            ):
                sync_dir(job)
                return 0
            if terminating:
                return 75
            # The native attempt counter starts at scan restoration. A pod can also
            # be evicted repeatedly while verifying a large private input before that.
            with db:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS worker_launch(id INTEGER PRIMARY KEY, generation INTEGER, retries INTEGER)"
                )
                generation = db.execute("SELECT generation FROM progress WHERE id=1").fetchone()[0]
                previous = db.execute("SELECT generation,retries FROM worker_launch WHERE id=1").fetchone()
                retries = previous[1] + 1 if previous and previous[0] == generation else 0
                db.execute("INSERT OR REPLACE INTO worker_launch VALUES(1,?,?)", (generation, retries))
            if retries >= 3 and os.environ.get("CHECKPOINT_STABLE_CAPACITY") != "1":
                print(
                    "repeated worker interruptions before durable progress; requesting stable capacity",
                    file=sys.stderr,
                )
                return 78
            pending = job / ".result.pending"
            with pending.open("wb") as output:
                # Keep attempts serialized even if only the supervising process dies.
                with subprocess.Popen(
                    [str(worker), str(job)], stdout=subprocess.PIPE, pass_fds=(lock.fileno(),)
                ) as child:
                    with child.stdout:
                        if forced_retry:
                            child.kill()
                        elif terminating:
                            child.send_signal(signal.SIGTERM)
                        checksum = hashlib.sha256()
                        while block := child.stdout.read(1024 * 1024):
                            output.write(block)
                            checksum.update(block)
                    code = child.wait()
                child = None
                signal.setitimer(signal.ITIMER_REAL, 0)
                if code not in (-signal.SIGKILL, -signal.SIGTERM, 75, 78):
                    # A reported success, graceful pause, or permanent input error ends
                    # the ungraceful sequence. A dead supervisor cannot clear this row.
                    with db:
                        db.execute("DELETE FROM worker_launch WHERE id=1")
                if forced_retry and code:
                    return 75
                if code:
                    return code if code > 0 else 128 - code
                if status(db)["status"] != "complete":
                    return 75
                output.flush()
                os.fsync(output.fileno())
            with db:
                db.execute(
                    "INSERT OR REPLACE INTO result_receipt SELECT 1, checksum, ?, ? FROM progress WHERE id=1",
                    (pending.stat().st_size, checksum.hexdigest()),
                )
            pending.replace(result)
            sync_dir(job)
            return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", type=Path, default=WORKER)
    commands = parser.add_subparsers(dest="action", required=True)
    start = commands.add_parser("start", help="ingest an immutable copy and run the query in this process")
    start.add_argument("job", type=Path)
    start.add_argument("input", type=Path)
    every_help = "periodic checkpoint interval in row groups (default for new jobs: 0, disabled)"
    start.add_argument("--every", type=int, default=DEFAULT_CADENCE, help=every_help)
    for name, description in (
        (
            "identify-ducklake",
            "fingerprint the snapshot and files of a closed catalog before submitting a Job",
        ),
        ("prepare-ducklake", "pin a fingerprinted closed catalog for a managed job"),
        ("start-ducklake", "pin a local DuckLake table and run the resumable aggregation"),
        ("run-ducklake", "start or resume a controller-managed job and publish job/result.tsv"),
    ):
        lake = commands.add_parser(name, help=description)
        if name != "identify-ducklake":
            lake.add_argument("job", type=Path)
        lake.add_argument("catalog", type=Path)
        lake.add_argument("table")
        if name == "prepare-ducklake":
            lake.add_argument("--runner-lock-fd", type=int, help=argparse.SUPPRESS)
        if name in ("prepare-ducklake", "run-ducklake"):
            lake.add_argument(
                "--submission-sha256",
                required=name == "prepare-ducklake",
                help="expected catalog and input fingerprint returned by identify-ducklake",
            )
        if name == "run-ducklake":
            lake.add_argument(
                "--pause-budget",
                type=float,
                default=90,
                help="seconds from SIGTERM until the runner cuts off the final save and retries from durable state",
            )
            lake.add_argument("--sql", help="warehouse SQL to admit to this resumable operator")
        lake.add_argument("--schema", default="main")
        lake.add_argument("--snapshot", type=int, required=name != "start-ducklake")
        lake.add_argument(
            "--every", type=int, default=None if name == "run-ducklake" else DEFAULT_CADENCE, help=every_help
        )
    admission = commands.add_parser(
        "admit-ducklake", help="check whether the supplied warehouse SQL has a resumable shape"
    )
    admission.add_argument("table")
    admission.add_argument("--sql", required=True)
    admission.add_argument("--lake", default="lake")
    admission.add_argument("--schema", default="main")
    for name in ("resume", "checkpoint", "status"):
        sub = commands.add_parser(name)
        sub.add_argument("job", type=Path)
        if name == "checkpoint":
            sub.add_argument("--pause", action="store_true")
            sub.add_argument("--timeout", type=float, default=60)
    args = parser.parse_args()
    if args.action == "admit-ducklake":
        admit_query(args.sql, args.lake, args.schema, args.table)
        print(json.dumps({"supported_shape": True, "required_types": {"k": "BIGINT", "v": "BIGINT"}}))
        return
    worker = args.worker.resolve()
    if args.action == "identify-ducklake":
        with tempfile.TemporaryDirectory() as tmp:
            print(
                create_lake(
                    Path(tmp) / "job",
                    args.catalog,
                    args.schema,
                    args.table,
                    worker,
                    snapshot=args.snapshot,
                    identify=True,
                )
            )
        return
    job = args.job.resolve()
    if args.action == "run-ducklake":
        sys.exit(run_lake(job, args, worker))
    if args.action == "prepare-ducklake":
        with runner_lock(job, args.runner_lock_fd), preparation_workspace(job) as scratch:
            if (job.parent / f".{job.name}.submission.json").exists():
                raise ValueError("warehouse submission requires prepare_ducklake on its writer")
            create_lake(
                job,
                args.catalog,
                args.schema,
                args.table,
                worker,
                args.every,
                args.snapshot,
                expected=args.submission_sha256,
                scratch=scratch,
            )
        return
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
