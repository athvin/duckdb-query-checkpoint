"""Process-level DuckLake snapshot and eviction tests, using stock DuckDB as the SQL oracle."""

from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import tempfile
import time
import unittest
import unittest.mock
import sqlite3

import duckdb

import checkpoint as cp

FILE = 1 << 32
WORKER = cp.WORKER.resolve()
CTL = Path(cp.__file__).resolve()
TABLE = "lake.main.facts"
QUERY = "SELECT k, count(*), sum(v) FROM {} GROUP BY k"


def numbers(log, key):
    return [int(line.split()[1]) for line in log.splitlines() if line.startswith(key + " ")]


class DuckLakeRecovery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.catalog = self.root / "warehouse.ducklake"
        self.job = self.root / "job"
        self.attempts = 0

    @contextmanager
    def lake(self):
        with closing(duckdb.connect()) as con:
            con.execute("SET threads=1")
            path = str(self.catalog).replace("'", "''")
            con.execute(f"ATTACH 'ducklake:{path}' AS lake")
            yield con

    def fixture(self, files=3, *, inline=0, rows=24_591):
        with self.lake() as con:
            con.execute(f"CREATE TABLE {TABLE}(k BIGINT, v BIGINT)")
            con.execute("CALL lake.set_option('parquet_row_group_size','4096',table_name=>'facts')")
            con.execute(f"CALL lake.set_option('data_inlining_row_limit',{inline},table_name=>'facts')")
            for i in range(files):
                con.execute(
                    f"""INSERT INTO {TABLE}
                    SELECT CASE WHEN i%37=0 THEN NULL ELSE (i%211)-105 END,
                           CASE WHEN i%211=1 OR i%13=0 THEN NULL WHEN i%3=0 THEN 9223372036854775807
                                ELSE (-9223372036854775807 - 1)::BIGINT END
                    FROM range({i*rows}, {(i+1)*rows}) t(i)"""
                )

    def pin(self, *, snapshot=None, schema="main", table="facts", every=2):
        cp.create_lake(self.job, self.catalog, schema, table, WORKER, every, snapshot)
        with closing(cp.connect(self.job)) as db:
            self.snapshot = db.execute("SELECT version FROM lake_source").fetchone()[0]
        qualified = ".".join('"' + s.replace('"', '""') + '"' for s in ("lake", schema, table))
        with self.lake() as con:
            result = con.execute(QUERY.format(f"{qualified} AT (VERSION => {self.snapshot})"))
            self.header = "\t".join(str(c[1]) for c in result.description)
            self.rows = sorted(
                "\t".join("NULL" if x is None else str(x) for x in row) for row in result.fetchall()
            )

    def cwd(self):
        self.attempts += 1
        path = self.root / f"pod-{self.attempts}"
        path.mkdir()
        return path

    def resume(self, *, ok=True):
        proc = subprocess.run(
            [sys.executable, str(CTL), "--worker", str(WORKER), "resume", str(self.job)],
            cwd=self.cwd(),
            env={**os.environ, "DUCKDB_CP_TRACE": "1"},
            capture_output=True,
            text=True,
            timeout=60,
        )
        if ok:
            self.assertEqual(proc.returncode, 0, proc.stderr)
            header, *rows = proc.stdout.splitlines()
            self.assertEqual(header, self.header)
            self.assertEqual(sorted(rows), self.rows)
        else:
            self.assertNotEqual(proc.returncode, 0)
            self.assertFalse(proc.stdout)
        return proc.stderr

    def status(self):
        with closing(cp.connect(self.job)) as db:
            return cp.status(db)

    @contextmanager
    def stopped(self, at):
        directory = self.cwd()
        err = directory / "log"
        with err.open("w") as log, subprocess.Popen(
            [str(WORKER), str(self.job)],
            cwd=directory,
            stdout=subprocess.DEVNULL,
            stderr=log,
            env={**os.environ, "DUCKDB_CP_TRACE": "1", "DUCKDB_CP_STOP": at},
        ) as proc:
            try:
                until = time.monotonic() + 40
                while time.monotonic() < until:
                    pid, state = os.waitpid(proc.pid, os.WNOHANG | os.WUNTRACED)
                    if pid:
                        self.assertTrue(os.WIFSTOPPED(state), err.read_text())
                        self.assertIn("STOP " + at.replace(":", " "), err.read_text().splitlines())
                        break
                    time.sleep(0.01)
                else:
                    self.fail(err.read_text())
                yield proc
            finally:
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=15)

    def kill(self, at):
        with self.stopped(at) as proc:
            proc.kill()
            self.assertEqual(proc.wait(10), -signal.SIGKILL)

    def test_empty_table_and_idempotent_result(self):
        self.fixture(files=0)
        self.pin()
        self.resume()
        self.assertEqual(numbers(self.resume(), "decoded"), [])
        self.assertEqual(self.rows, [])

    def managed_command(self, every=2):
        return [
            sys.executable,
            str(CTL),
            "--worker",
            str(WORKER),
            "run-ducklake",
            str(self.job),
            str(self.catalog),
            "facts",
            "--snapshot",
            str(self.snapshot),
            *(["--every", str(every)] if every is not None else []),
        ]

    def managed(self, *extra, ok=True, every=2):
        result = subprocess.run(
            [*self.managed_command(every), *extra],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode == 0, ok, result.stderr)
        return result

    def test_controller_reuses_existing_pin_and_publishes_once(self):
        self.fixture()
        self.pin()
        self.catalog.rename(self.root / "offline")
        self.managed(every=None)
        result = self.job / "result.tsv"
        header, *rows = result.read_text().splitlines()
        self.assertEqual((header, sorted(rows)), (self.header, self.rows))
        first = result.stat()
        self.managed()
        self.assertEqual((first.st_ino, first.st_mtime_ns), (result.stat().st_ino, result.stat().st_mtime_ns))
        for change in (("--snapshot", str(self.snapshot + 1)), ("--schema", "other"), ("--every", "8")):
            with self.subTest(change=change):
                self.assertIn("different DuckLake submission", self.managed(*change, ok=False).stderr)

    def test_controller_publication_can_be_retried_after_an_output_error(self):
        self.fixture()
        self.pin()
        self.resume()
        pending = self.job / ".result.pending"
        pending.mkdir()
        self.managed(ok=False)
        self.assertFalse((self.job / "result.tsv").exists())
        pending.rmdir()
        self.managed()
        self.assertEqual(sorted((self.job / "result.tsv").read_text().splitlines()[1:]), self.rows)

    def test_controller_racing_with_active_attempt_preserves_owner(self):
        self.fixture()
        self.pin()
        trace = self.root / "owner.log"
        with trace.open("w") as log, subprocess.Popen(
            self.managed_command(),
            stderr=log,
            start_new_session=True,
            env={**os.environ, "DUCKDB_CP_STOP": "mid_group:3"},
        ) as owner:
            try:
                end = time.monotonic() + 20
                while "STOP mid_group 3" not in trace.read_text():
                    self.assertIsNone(owner.poll(), trace.read_text())
                    self.assertLess(time.monotonic(), end, trace.read_text())
                    time.sleep(0.01)
                saved = self.status()
                self.managed(ok=False)
                owner.kill()
                owner.wait(10)
                # The still-live native worker inherits the runner lock.
                self.managed(ok=False)
                self.assertEqual(self.status(), saved)
                self.assertFalse((self.job / "result.tsv").exists())
            finally:
                try:
                    os.killpg(owner.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                owner.wait(10)
        end = time.monotonic() + 10
        while True:
            proc = subprocess.run(self.managed_command(), capture_output=True, timeout=20)
            if proc.returncode == 0:
                break
            self.assertIn(b"temporarily unavailable", proc.stderr.lower())
            self.assertLess(time.monotonic(), end)
        self.assertEqual(sorted((self.job / "result.tsv").read_text().splitlines()[1:]), self.rows)

    def test_writer_submits_while_attached_and_readable_after_cleanup(self):
        self.fixture(files=2)
        with self.lake() as writer:
            writer.execute(f"DELETE FROM {TABLE} WHERE k=-25")
            sql = "SELECT k,count(*),sum(v) FROM lake.main.facts GROUP BY k"
            expected = writer.execute(sql).fetchall()
            self.snapshot = cp.prepare_ducklake(writer, self.job, "facts", sql=sql, cadence=2)
            writer.execute(f"INSERT INTO {TABLE} VALUES (99999,12)")
            for data, deletion in writer.execute(
                "SELECT data_file, delete_file FROM ducklake_list_files('lake','facts')"
            ).fetchall():
                for path in (data, deletion):
                    if path:
                        Path(path).unlink(missing_ok=True)
            self.managed()
        rows = (self.job / "result.tsv").read_text().splitlines()[1:]
        self.assertEqual(
            sorted(rows), sorted("\t".join("NULL" if v is None else str(v) for v in row) for row in expected)
        )

    def test_writer_retry_uses_original_snapshot_and_rejects_a_replaced_catalog(self):
        self.fixture(files=1)
        sql = QUERY.format(TABLE)
        with self.lake() as writer:
            snapshot = writer.execute("FROM ducklake_current_snapshot('lake')").fetchone()[0]
            with unittest.mock.patch.object(cp, "create_lake", side_effect=OSError("pin interrupted")):
                with self.assertRaisesRegex(OSError, "pin interrupted"):
                    cp.prepare_ducklake(writer, self.job, "facts", sql=sql, cadence=2)
            writer.execute(f"INSERT INTO {TABLE} VALUES (1,100)")
            self.assertEqual(cp.prepare_ducklake(writer, self.job, "facts", sql=sql), snapshot)
            self.assertEqual(cp.prepare_ducklake(writer, self.job, "facts", sql=sql, cadence=2), snapshot)
        self.catalog.rename(self.root / "replaced")
        self.fixture(files=1)
        with self.lake() as other:
            with self.assertRaisesRegex(ValueError, "different DuckLake submission"):
                cp.prepare_ducklake(other, self.job, "facts", sql=sql, cadence=2)

    def test_repeated_termination_during_worker_startup_reaches_stable_capacity(self):
        self.fixture(files=1)
        self.pin()
        mark = self.root / "starting"
        wrapper = self.root / "startup-worker"
        wrapper.write_text(
            f"#!{sys.executable}\nimport os,signal\nfrom pathlib import Path\n"
            f"Path({str(mark)!r}).touch()\nos.kill(os.getpid(),signal.SIGSTOP)\n"
        )
        wrapper.chmod(0o755)
        command = self.managed_command()
        command[command.index("--worker") + 1] = str(wrapper)
        for _ in range(3):
            mark.unlink(missing_ok=True)
            with subprocess.Popen([*command, "--pause-budget", "0"]) as proc:
                end = time.monotonic() + 10
                while not mark.exists():
                    self.assertIsNone(proc.poll())
                    self.assertLess(time.monotonic(), end)
                    time.sleep(0.01)
                proc.terminate()
                self.assertEqual(proc.wait(timeout=5), 75)
        self.assertEqual(subprocess.run(self.managed_command(), capture_output=True).returncode, 78)
        with unittest.mock.patch.dict(os.environ, {"CHECKPOINT_STABLE_CAPACITY": "1"}):
            self.managed()
        self.assertEqual(sorted((self.job / "result.tsv").read_text().splitlines()[1:]), self.rows)

    def test_managed_grace_cutoff_resumes_from_prior_generation(self):
        self.fixture(files=1)
        self.pin()
        trace = self.root / "stopped.log"
        with trace.open("w") as log, subprocess.Popen(
            [*self.managed_command(), "--pause-budget", "0.15"],
            stderr=log,
            start_new_session=True,
            env={**os.environ, "DUCKDB_CP_STOP": "mid_group:3"},
        ) as proc:
            try:
                end = time.monotonic() + 20
                while "STOP mid_group 3" not in trace.read_text():
                    self.assertIsNone(proc.poll(), trace.read_text())
                    self.assertLess(time.monotonic(), end, trace.read_text())
                    time.sleep(0.01)
                proc.terminate()
                self.assertEqual(proc.wait(timeout=5), 75, trace.read_text())
            finally:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        self.assertEqual(self.status()["next_row_group"], 2)
        self.managed()
        self.assertEqual(sorted((self.job / "result.tsv").read_text().splitlines()[1:]), self.rows)

    def test_unsupported_warehouse_sql_rejected_before_submission(self):
        self.fixture(files=0)
        with self.lake() as writer:
            for sql in (
                "SELECT count(*) FROM lake.facts",
                "SELECT k,count(*),sum(v) FROM lake.other GROUP BY k",
                "SELECT k,count(*),sum(v) FROM lake.facts GROUP BY k ORDER BY k",
            ):
                with self.subTest(sql=sql), self.assertRaisesRegex(ValueError, "unsupported resumable SQL"):
                    cp.prepare_ducklake(writer, self.job, "facts", sql=sql)
            writer.execute("CREATE TABLE lake.wrong(k VARCHAR,v BIGINT)")
            with self.assertRaisesRegex(ValueError, "must be BIGINT"):
                cp.prepare_ducklake(
                    writer, self.job, "wrong", sql="SELECT k,count(*),sum(v) FROM lake.wrong GROUP BY k"
                )
        self.assertFalse(self.job.exists())

    def test_cold_submission_binds_catalog_and_unread_file_bytes(self):
        with self.lake() as con:
            con.execute(f"CREATE TABLE {TABLE}(k BIGINT,v BIGINT)")
            con.execute("CALL lake.set_option('data_inlining_row_limit',0,table_name=>'facts')")
            for value in (10, 20):
                con.execute(f"INSERT INTO {TABLE} SELECT 1,{value} FROM range(32768)")
            files = sorted(
                Path(row[0])
                for row in con.execute("SELECT data_file FROM ducklake_list_files('lake','facts')").fetchall()
            )
            self.snapshot = con.execute("FROM ducklake_current_snapshot('lake')").fetchone()[0]
        self.managed(ok=False)
        token = subprocess.check_output(
            [
                sys.executable,
                str(CTL),
                "--worker",
                str(WORKER),
                "identify-ducklake",
                str(self.catalog),
                "facts",
                "--snapshot",
                str(self.snapshot),
            ],
            text=True,
        ).strip()
        original = files[1].read_bytes()
        files[1].write_bytes(files[0].read_bytes())
        self.assertEqual(len(original), files[1].stat().st_size)
        self.assertIn("checksum mismatch", self.managed("--submission-sha256", token, ok=False).stderr)
        self.assertFalse(self.job.exists())
        files[1].write_bytes(original)
        # Replace the entire warehouse at the same catalog path and reuse the snapshot number.
        backup = self.root / "original.catalog"
        self.catalog.rename(backup)
        self.fixture(files=2)
        self.assertIn("checksum mismatch", self.managed("--submission-sha256", token, ok=False).stderr)
        backup.replace(self.catalog)
        self.managed("--submission-sha256", token)
        self.assertIn("1\t65536\t983040", (self.job / "result.tsv").read_text())
        self.assertIn("fingerprint", self.managed("--submission-sha256", "0" * 64, ok=False).stderr)

    def test_retry_reclaims_an_interrupted_submissions_private_copies(self):
        self.fixture(files=1)
        other = self.root / "unrelated"
        other.write_text("keep")
        interrupted = """import os,signal,sys
from pathlib import Path
import checkpoint as cp
job=Path(sys.argv[1])
with cp.runner_lock(job), cp.preparation_workspace(job) as work:
    (work/'unfinished-input').write_bytes(bytes(65536))
    os.kill(os.getpid(),signal.SIGKILL)
"""
        attempt = subprocess.run([sys.executable, "-c", interrupted, str(self.job)], cwd=CTL.parent)
        self.assertEqual(attempt.returncode, -signal.SIGKILL)
        stale = self.root / ".job.preparation" / "work" / "unfinished-input"
        self.assertTrue(stale.is_file())
        with self.lake() as writer:
            self.snapshot = cp.prepare_ducklake(writer, self.job, "facts", sql=QUERY.format(TABLE), cadence=2)
        self.assertFalse(stale.exists())
        self.assertEqual(other.read_text(), "keep")
        self.managed()

    def test_managed_term_during_cold_pin_cancels_export_and_retries(self):
        self.fixture(files=1)
        with self.lake() as con:
            self.snapshot = con.execute("FROM ducklake_current_snapshot('lake')").fetchone()[0]
            expected = con.execute(QUERY.format(TABLE)).fetchall()
        token = subprocess.check_output(
            [
                sys.executable,
                str(CTL),
                "identify-ducklake",
                str(self.catalog),
                "facts",
                "--snapshot",
                str(self.snapshot),
            ],
            text=True,
        ).strip()
        wrapper = self.root / "stopped-pin"
        mark = self.root / "pin-entered"
        wrapper.write_text(
            f"#!{sys.executable}\nimport os,signal\nfrom pathlib import Path\n"
            f"Path({str(mark)!r}).touch()\nos.kill(os.getpid(),signal.SIGSTOP)\n"
        )
        wrapper.chmod(0o755)
        command = self.managed_command()
        command[command.index("--worker") + 1] = str(wrapper)
        with subprocess.Popen([*command, "--submission-sha256", token]) as proc:
            try:
                end = time.monotonic() + 12
                while not mark.exists():
                    self.assertIsNone(proc.poll())
                    self.assertLess(time.monotonic(), end)
                    time.sleep(0.01)
                proc.terminate()
                self.assertEqual(proc.wait(5), 75)
            finally:
                if proc.poll() is None:
                    proc.kill()
        self.assertFalse(self.job.exists())
        self.managed("--submission-sha256", token)
        actual = (self.job / "result.tsv").read_text().splitlines()[1:]
        self.assertEqual(
            sorted(actual),
            sorted("\t".join("NULL" if val is None else str(val) for val in row) for row in expected),
        )
        self.assertFalse((self.root / ".job.preparation" / "work").exists())

    def test_missing_control_queue_is_reported(self):
        self.fixture(files=0)
        self.pin()
        for invalid in (float("nan"), float("inf"), -1):
            with self.assertRaisesRegex(ValueError, "finite and nonnegative"):
                cp.request(self.job, True, invalid)
        (self.job / "control.sqlite").unlink()
        with self.assertRaisesRegex(ValueError, "control queue is missing"):
            cp.request(self.job, True, 1)

    def test_offline_fingerprint_requires_a_closed_clean_catalog(self):
        self.fixture(files=1)
        with self.lake() as con:
            snapshot = con.execute("FROM ducklake_current_snapshot('lake')").fetchone()[0]
            args = [
                sys.executable,
                str(CTL),
                "identify-ducklake",
                str(self.catalog),
                "facts",
                "--snapshot",
                str(snapshot),
            ]
            busy = subprocess.run(args, capture_output=True, text=True)
            self.assertNotEqual(busy.returncode, 0)
            self.assertIn("writer", busy.stderr)
        wal = Path(str(self.catalog) + ".wal.checkpoint")
        wal.write_bytes(b"unfinished checkpoint")
        unfinished = subprocess.run(args, capture_output=True, text=True)
        self.assertNotEqual(unfinished.returncode, 0)
        self.assertIn("WAL", unfinished.stderr)
        wal.unlink()
        self.assertEqual(len(subprocess.check_output(args, text=True).strip()), 64)

    def test_same_size_private_file_corruption_is_rejected(self):
        self.fixture(files=2)
        self.pin()
        self.kill("mid_group:3")
        path = next((self.job / "objects").glob("*.parquet"))
        path.chmod(0o600)
        with path.open("r+b") as stream:
            stream.write(b"XXXX")
        self.assertIn("object checksum mismatch", self.resume(ok=False))

    def test_completed_result_corruption_is_repaired(self):
        self.fixture(files=1)
        self.pin()
        self.managed()
        output = self.job / "result.tsv"
        expected = output.read_bytes()
        for bad in (b"", b"X" + expected[1:]):
            output.write_bytes(bad)
            self.managed()
            self.assertEqual(output.read_bytes(), expected)

    def test_pause_queued_during_exclusive_write_without_a_second_payload(self):
        self.fixture(files=2)
        self.pin(every=2)
        # A status-only update on the row containing the aggregate rewrites its
        # overflow pages on SQLite. A late acknowledgement must only touch metadata.
        with closing(cp.connect(self.job)) as db, db:
            db.execute(
                """CREATE TRIGGER reject_payload_rewrite BEFORE UPDATE ON progress
                          WHEN NEW.generation = OLD.generation
                          BEGIN SELECT RAISE(ABORT,'second aggregate write'); END"""
            )
        with self.stopped("write:4") as proc:
            with self.assertRaisesRegex(TimeoutError, "remains queued"):
                cp.request(self.job, True, 0.12)
            with closing(sqlite3.connect(self.job / "control.sqlite")) as q:
                self.assertEqual(q.execute("SELECT count(*) FROM pending WHERE pause=1").fetchone()[0], 1)
            proc.send_signal(signal.SIGCONT)
            self.assertEqual(proc.wait(15), 0)
        self.assertEqual(
            (self.status()["next_row_group"], self.status()["generation"], self.status()["status"]),
            (4, 2, "paused"),
        )
        self.resume()

    def test_repeated_loss_advances_then_requests_stable_capacity(self):
        self.fixture(files=2)
        self.pin(every=4)
        for expected in (4, 4, 6, 6, 6, 6):
            self.kill("mid_group:6")
            self.assertEqual(self.status()["next_row_group"], expected)
        stuck = subprocess.run([str(WORKER), str(self.job)], capture_output=True, text=True)
        self.assertEqual(stuck.returncode, 78, stuck.stderr)
        with unittest.mock.patch.dict(os.environ, {"CHECKPOINT_STABLE_CAPACITY": "1"}):
            self.resume()

    def test_multi_file_nullable_extreme_aggregates(self):
        self.fixture()
        self.pin()
        trace = numbers(self.resume(), "decoded")
        self.assertGreaterEqual(len(set(n >> 32 for n in trace)), 3)
        self.assertIn("NULL", "".join(self.rows))
        self.assertTrue(
            any(abs(int(s.split("\t")[2])) > (1 << 63) - 1 for s in self.rows if not s.endswith("NULL"))
        )

    def test_inline_only(self):
        self.fixture(files=1, inline=1000, rows=93)
        with self.lake() as con:
            self.assertEqual(con.execute("FROM ducklake_list_files('lake','facts')").fetchall(), [])
        self.pin()
        self.kill("mid_group:0")
        self.resume()

    def test_inline_and_parquet_with_deletes(self):
        self.fixture(files=1, inline=100)
        with self.lake() as con:
            con.execute(f"INSERT INTO {TABLE} VALUES (982,13),(983,NULL),(985,12)")
            con.execute(f"DELETE FROM {TABLE} WHERE k=982 OR k=-99")
        self.pin()
        self.kill("mid_group:2")
        self.resume()

    def test_persisted_delete_files(self):
        self.fixture()
        with self.lake() as con:
            con.execute(f"DELETE FROM {TABLE} WHERE k BETWEEN -11 AND 11")
            self.assertTrue(
                con.execute("SELECT count(delete_file) FROM ducklake_list_files('lake','facts')").fetchone()[
                    0
                ]
            )
        self.pin()
        self.kill("mid_group:3")
        self.resume()

    def test_update_key_and_value_before_snapshot(self):
        self.fixture()
        with self.lake() as con:
            con.execute(f"UPDATE {TABLE} SET k=100000+k,v=42 WHERE k<0")
        self.pin()
        self.resume()

    def test_historical_snapshot_ignores_later_writes(self):
        self.fixture()
        with self.lake() as con:
            before = con.execute("FROM ducklake_current_snapshot('lake')").fetchone()[0]
            con.execute(f"DELETE FROM {TABLE} WHERE k IS NOT NULL")
            con.execute(f"INSERT INTO {TABLE} VALUES (100000,99)")
        self.pin(snapshot=before)
        self.resume()

    def test_updates_deletes_and_appends_between_attempts(self):
        self.fixture()
        self.pin()
        self.kill("mid_group:3")
        with self.lake() as con:
            con.execute(f"UPDATE {TABLE} SET v=0 WHERE k<0")
            con.execute(f"DELETE FROM {TABLE} WHERE k>=0")
            con.execute(f"INSERT INTO {TABLE} VALUES (99999,42)")
        self.assertEqual(numbers(self.resume(), "decoded")[0], 2)

    def test_same_file_resume_skips_committed_groups(self):
        self.fixture(files=1)
        self.pin()
        self.kill("mid_group:5")
        self.assertEqual((self.status()["next_file"], self.status()["next_row_group"]), (0, 4))
        self.assertEqual(numbers(self.resume(), "decoded"), [4, 5, 6])

    def test_removed_original_file_does_not_change_resume_cursor(self):
        self.fixture()
        self.pin(every=1)
        self.kill(f"mid_group:{FILE+2}")
        with self.lake() as con:
            path = Path(
                con.execute("SELECT min(data_file) FROM ducklake_list_files('lake','facts')").fetchone()[0]
            )
        path.rename(path.with_suffix(".hidden"))
        self.assertEqual(numbers(self.resume(), "decoded")[0], FILE + 2)

    def test_three_worker_replacements(self):
        self.fixture()
        self.pin(every=1)
        for unit in (2, FILE + 1, 2 * FILE + 3):
            self.kill(f"mid_group:{unit}")
            self.assertEqual(
                (self.status()["next_file"], self.status()["next_row_group"]), divmod(unit, FILE)
            )
        self.assertEqual(numbers(self.resume(), "decoded")[0], 2 * FILE + 3)

    def test_sigterm_pauses_at_boundary(self):
        self.fixture()
        self.pin(every=0)
        with self.stopped("mid_group:3") as proc:
            proc.terminate()
            proc.send_signal(signal.SIGCONT)
            self.assertEqual(proc.wait(20), 0)
        self.assertEqual(self.status()["status"], "paused")
        self.assertEqual(numbers(self.resume(), "decoded")[0], 4)

    def test_default_cadence_saves_first_progress_on_sigterm(self):
        self.fixture(files=1, rows=4096 * 14)
        with self.lake() as writer:
            sql = QUERY.format(TABLE)
            expected = sorted(
                "\t".join("NULL" if v is None else str(v) for v in row)
                for row in writer.execute(sql).fetchall()
            )
            self.snapshot = cp.prepare_ducklake(writer, self.job, "facts", sql=sql)
        with self.stopped("mid_group:9") as proc:
            self.assertEqual(self.status()["generation"], 0)
            with self.assertRaisesRegex(ValueError, "use checkpoint --pause"):
                cp.request(self.job, False, 0)
            proc.terminate()
            proc.send_signal(signal.SIGCONT)
            self.assertEqual(proc.wait(20), 0)
        state = self.status()
        self.assertEqual((state["status"], state["generation"], state["next_row_group"]), ("paused", 1, 10))
        self.managed(every=None)
        self.assertEqual(sorted((self.job / "result.tsv").read_text().splitlines()[1:]), expected)
        self.assertEqual(
            (self.status()["generation"], self.status()["state_bytes"]), (1, state["state_bytes"])
        )

    def test_uninterrupted_managed_output_needs_no_checkpoint(self):
        self.fixture(files=2)
        with self.lake() as writer:
            self.snapshot = cp.prepare_ducklake(writer, self.job, "facts", sql=QUERY.format(TABLE))
        self.managed(every=None)
        with closing(cp.connect(self.job)) as db:
            self.assertEqual(
                db.execute("SELECT generation,cursor,length(payload) FROM progress").fetchone(), (0, 0, 0)
            )
            self.assertIsNone(db.execute("SELECT layout FROM lake_source").fetchone()[0])
            self.assertEqual(cp.status(db)["status"], "complete")
        result = self.job / "result.tsv"
        expected = result.read_bytes()
        inode = result.stat().st_ino
        self.managed(every=None)
        self.assertEqual(result.stat().st_ino, inode)
        result.unlink()
        self.managed(every=None)
        self.assertEqual(sorted(result.read_bytes().splitlines()), sorted(expected.splitlines()))
        self.assertEqual(self.status()["generation"], 0)

    def test_explicit_pause_acknowledges_durable_generation(self):
        self.fixture()
        self.pin(every=0)
        with self.stopped("mid_group:2") as proc:
            with closing(cp.connect(self.job)) as db, db:
                token = db.execute("INSERT INTO requests(pause) VALUES(1)").lastrowid
            proc.send_signal(signal.SIGCONT)
            self.assertEqual(proc.wait(20), 0)
        with closing(cp.connect(self.job)) as db:
            self.assertEqual(
                db.execute("SELECT acknowledged FROM requests WHERE id=?", (token,)).fetchone()[0],
                cp.status(db)["generation"],
            )
        self.assertEqual(numbers(self.resume(), "decoded")[0], 3)

    def test_kill_inside_sqlite_publish(self):
        self.fixture()
        self.pin()
        self.kill("write:4")
        self.assertEqual(numbers(self.resume(), "decoded")[0], 2)

    def test_kill_after_commit(self):
        self.fixture()
        self.pin()
        self.kill("committed:4")
        self.assertEqual(numbers(self.resume(), "decoded")[0], 4)

    def test_file_compaction_between_attempts(self):
        self.fixture()
        self.pin()
        self.kill("mid_group:3")
        with self.lake() as con:
            before = con.execute("SELECT count(*) FROM ducklake_list_files('lake','facts')").fetchone()[0]
            con.execute(
                "CALL ducklake_merge_adjacent_files('lake','facts',min_file_size=>1,max_file_size=>536870912)"
            )
            after = con.execute("SELECT count(*) FROM ducklake_list_files('lake','facts')").fetchone()[0]
            self.assertLess(after, before)
        self.resume()

    def test_column_rename_and_default_for_older_files(self):
        with self.lake() as con:
            con.execute(f"CREATE TABLE {TABLE}(old_k BIGINT)")
            con.execute(f"INSERT INTO {TABLE} SELECT i%9 FROM range(15000)t(i)")
            con.execute(f"ALTER TABLE {TABLE} RENAME old_k TO k")
            con.execute(f"ALTER TABLE {TABLE} ADD COLUMN v BIGINT DEFAULT 73")
            con.execute(f"INSERT INTO {TABLE} VALUES(10,NULL)")
        self.pin()
        self.resume()

    def test_partitioned_table(self):
        self.fixture(files=0)
        with self.lake() as con:
            con.execute(f"ALTER TABLE {TABLE} SET PARTITIONED BY (k)")
            con.execute(f"INSERT INTO {TABLE} SELECT i%4,i FROM range(32768)t(i)")
        self.pin(every=1)
        self.kill(f"mid_group:{FILE}")
        self.resume()

    def test_quoted_identifiers_and_column_order(self):
        self.catalog = self.root / "O'Brien.ducklake"
        with self.lake() as con:
            con.execute('CREATE SCHEMA lake."sales ledger"')
            con.execute('CREATE TABLE lake."sales ledger"."my""table"(ignored VARCHAR, v BIGINT, k BIGINT)')
            con.execute("""INSERT INTO lake."sales ledger"."my""table" VALUES ('x',9,2),('y',8,2)""")
        self.pin(schema="sales ledger", table='my"table')
        self.resume()

    def test_original_catalog_replaced_after_pin(self):
        self.fixture(files=1)
        self.pin()
        self.kill("mid_group:3")
        self.catalog.rename(self.root / "old.catalog")
        self.fixture(files=1)
        self.resume()

    def test_live_catalog_snapshot_expired_with_files_retained(self):
        self.fixture(files=1)
        self.pin()
        self.kill("mid_group:3")
        with self.lake() as con:
            con.execute(f"INSERT INTO {TABLE} VALUES(19,23)")
            con.execute(f"CALL ducklake_expire_snapshots('lake',versions=>[{self.snapshot}])")
            self.assertEqual(
                con.execute(
                    "SELECT count(*) FROM lake.snapshots() WHERE snapshot_id=?", [self.snapshot]
                ).fetchone()[0],
                0,
            )
        self.resume()

    def test_future_snapshot_rejected(self):
        self.fixture(files=0)
        with self.assertRaises(subprocess.CalledProcessError):
            self.pin(snapshot=100000)
        self.assertFalse(self.job.exists())

    def test_missing_catalog_is_not_created(self):
        with self.assertRaises(FileNotFoundError):
            self.pin()
        self.assertFalse(self.catalog.exists())
        self.assertFalse(self.job.exists())

    def test_wrong_physical_type(self):
        with self.lake() as con:
            con.execute(f"CREATE TABLE {TABLE}(k BIGINT,v INTEGER)")
        self.pin()
        self.assertIn("unsupported checkpoint plan", self.resume(ok=False))

    def test_tampered_snapshot_manifest(self):
        self.fixture(files=1)
        self.pin()
        with closing(cp.connect(self.job)) as db, db:
            db.execute("UPDATE lake_source SET version=version+1")
        self.assertIn("source identity", self.resume(ok=False))

    def test_layout_mismatch_fails_closed(self):
        self.fixture(files=1)
        self.pin()
        self.kill("mid_group:3")
        with closing(cp.connect(self.job)) as db, db:
            db.execute("UPDATE lake_source SET layout=NULL")
        self.assertIn("layout changed", self.resume(ok=False))

    def test_dropped_table_and_new_table_with_same_name(self):
        self.fixture()
        self.pin()
        self.kill("mid_group:3")
        with self.lake() as con:
            con.execute(f"DROP TABLE {TABLE}")
            con.execute(f"CREATE TABLE {TABLE} AS SELECT 9::BIGINT AS k, 92::BIGINT AS v")
        self.resume()

    def test_inline_flush_during_execution(self):
        self.fixture(files=1, inline=100)
        with self.lake() as con:
            con.execute(f"INSERT INTO {TABLE} VALUES (810,9),(811,NULL)")
        self.pin()
        with self.stopped("mid_group:2") as proc:
            with self.lake() as con:
                before = con.execute("SELECT count(*) FROM ducklake_list_files('lake','facts')").fetchone()[0]
                con.execute("CALL ducklake_flush_inlined_data('lake',table_name=>'facts')")
                after = con.execute("SELECT count(*) FROM ducklake_list_files('lake','facts')").fetchone()[0]
                self.assertGreater(after, before)
            proc.kill()
        self.resume()

    def test_missing_remaining_file_retry(self):
        self.fixture()
        self.pin()
        self.kill("mid_group:3")
        last = max((self.job / "objects").glob("*.parquet"))
        hidden = last.with_suffix(".hidden")
        last.rename(hidden)
        self.resume(ok=False)
        self.assertNotEqual(self.status()["status"], "complete")
        hidden.rename(last)
        self.resume()

    def test_catalog_copy_checksum(self):
        self.fixture(files=1)
        self.pin()
        path = self.job / "snapshot.ducklake"
        path.chmod(0o600)
        with path.open("ab") as stream:
            stream.write(b"changed")
        self.assertIn("checksum", self.resume(ok=False))

    def test_unannounced_kill_while_decoding(self):
        self.fixture(files=3, rows=131072)
        self.pin()
        with subprocess.Popen(
            [str(WORKER), str(self.job)],
            cwd=self.cwd(),
            env={**os.environ, "DUCKDB_CP_TRACE": "1"},
            stderr=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            text=True,
        ) as proc:
            for line in proc.stderr:
                if line.strip() == "decoded 5":
                    proc.kill()
                    break
            self.assertEqual(proc.wait(15), -signal.SIGKILL)
        saved = self.status()
        cursor = saved["next_file"] * FILE + saved["next_row_group"]
        self.assertGreaterEqual(cursor, 4)
        self.assertEqual(numbers(self.resume(), "decoded")[0], cursor)

    def test_global_layout_and_result_with_empty_deleted_file(self):
        self.fixture(files=0)
        with self.lake() as con:
            con.execute(f"INSERT INTO {TABLE} SELECT 10,i FROM range(18000)t(i)")
            con.execute(f"INSERT INTO {TABLE} SELECT 20,i FROM range(18000)t(i)")
            con.execute(f"DELETE FROM {TABLE} WHERE k=10")
        self.pin(every=1)
        self.resume()
        self.assertEqual(len(self.rows), 1)

    def test_parquet_and_puffin_delete_formats(self):
        for flag, suffix in ((False, ".parquet"), (True, ".puffin")):
            with self.subTest(deletion_vectors=flag):
                self.catalog = self.root / f"format-{flag}.ducklake"
                self.job = self.root / f"job-{flag}"
                self.fixture(files=2)
                with self.lake() as con:
                    con.execute(f"CALL lake.set_option('write_deletion_vectors',{flag},table_name=>'facts')")
                    con.execute(f"DELETE FROM {TABLE} WHERE k BETWEEN 2 AND 38")
                    deleted = con.execute(
                        "SELECT delete_file FROM ducklake_list_files('lake','facts') WHERE delete_file IS NOT NULL"
                    ).fetchall()
                    self.assertTrue(deleted)
                    self.assertTrue(all(path.endswith(suffix) for (path,) in deleted))
                self.pin()
                self.kill("mid_group:3")
                self.resume()

    def test_corrupt_original_parquet_page_does_not_change_pinned_input(self):
        self.fixture(files=1)
        self.pin(every=1)
        self.kill("mid_group:4")
        with self.lake() as con:
            path = Path(
                con.execute("SELECT data_file FROM ducklake_list_files('lake','facts')").fetchone()[0]
            )
            offset = con.execute(
                "SELECT coalesce(dictionary_page_offset,data_page_offset) FROM parquet_metadata(?) WHERE row_group_id=0 AND path_in_schema='k'",
                [str(path)],
            ).fetchone()[0]
        with path.open("r+b") as stream:
            stream.seek(offset)
            stream.write(bytes(64))
        with self.lake() as con, self.assertRaises(duckdb.Error):
            con.execute(QUERY.format(TABLE)).fetchall()
        self.assertEqual(numbers(self.resume(), "decoded")[0], 4)

    def test_output_after_lost_final_commit_acknowledgement(self):
        self.fixture(files=2)
        self.pin()
        self.resume()
        final = self.status()["completed_cursor"]
        self.job = self.root / "interrupted"
        self.pin()
        self.kill(f"output_commit:{final}")
        saved = self.status()
        self.assertEqual(saved["status"], "complete")
        self.assertEqual(
            numbers(self.resume(), "restored"), [saved["next_file"] * FILE + saved["next_row_group"]]
        )

    def test_two_jobs_interrupted_at_different_snapshots(self):
        self.fixture(files=2)
        self.pin()
        jobs = [(self.job, self.header, self.rows)]
        with self.stopped("mid_group:3") as first:
            with self.lake() as con:
                con.execute(f"INSERT INTO {TABLE} VALUES (9191,33),(9191,54)")
            self.job = self.root / "new-snapshot"
            self.pin()
            jobs.append((self.job, self.header, self.rows))
            with self.stopped("mid_group:3") as second:
                for process in (first, second):
                    process.terminate()
                    process.send_signal(signal.SIGCONT)
                for process in (first, second):
                    self.assertEqual(process.wait(20), 0)
        self.assertNotEqual(jobs[0][2], jobs[1][2])
        for self.job, self.header, self.rows in jobs:
            self.assertEqual(self.status()["status"], "paused")
            self.assertEqual(numbers(self.resume(), "decoded")[0], 4)

    def test_only_one_worker_can_publish_the_same_job(self):
        self.fixture(files=1)
        self.pin()
        with self.stopped("mid_group:3"):
            self.assertIn("job lock", self.resume(ok=False))
        self.resume()

    def test_start_ducklake_and_status_from_cli(self):
        self.fixture(files=2)
        self.pin()
        with self.lake() as con:
            con.execute(f"INSERT INTO {TABLE} VALUES(10000,12)")
        job = self.root / "cli-job"
        cli = [sys.executable, str(CTL), "--worker", str(WORKER)]
        run = subprocess.run(
            [
                *cli,
                "start-ducklake",
                str(job),
                str(self.catalog),
                "facts",
                "--snapshot",
                str(self.snapshot),
                "--every",
                "3",
            ],
            cwd=self.cwd(),
            text=True,
            capture_output=True,
            timeout=60,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        header, *rows = run.stdout.splitlines()
        self.assertEqual(header, self.header)
        self.assertEqual(sorted(rows), self.rows)
        status = json.loads(subprocess.check_output([*cli, "status", str(job)], text=True))
        self.assertEqual(status["snapshot"], self.snapshot)
        self.assertEqual(status["status"], "complete")
        self.assertGreater(status["completed_cursor"], 0)

    def test_randomized_snapshot_histories(self):
        self.fixture(files=1)
        rng = random.Random(495450)
        with self.lake() as con:
            versions = []
            for i in range(12):
                k = rng.randrange(-110, 110)
                if i % 3 == 0:
                    con.execute(f"INSERT INTO {TABLE} VALUES(?, ?),(NULL,NULL)", [k, rng.randrange(1000)])
                elif i % 3 == 1:
                    con.execute(f"DELETE FROM {TABLE} WHERE k BETWEEN ? AND ?", [k, k + 9])
                else:
                    con.execute(f"UPDATE {TABLE} SET v=? WHERE k BETWEEN ? AND ?", [i, k, k + 12])
                versions.append(con.execute("FROM ducklake_current_snapshot('lake')").fetchone()[0])
        for i in (2, 7, 11):
            with self.subTest(version=versions[i]):
                self.job = self.root / f"job-{i}"
                self.pin(snapshot=versions[i])
                self.kill("mid_group:1")
                self.resume()


if __name__ == "__main__":
    unittest.main(verbosity=2)
