"""Process-level recovery tests. Run with DuckDB 2.0.1's Python package as the independent oracle."""

import contextlib
import os
from pathlib import Path
import random
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

import duckdb
import checkpoint as cp

WORKER = Path(os.environ.get("CHECKPOINT_WORKER", cp.WORKER)).resolve()
CTL = Path(cp.__file__).resolve()
G = 4096


def parse(output):
    header, *lines = output.splitlines()
    return header.split("\t"), [tuple(None if x == "NULL" else int(x) for x in line.split("\t")) for line in lines]


def metrics(trace, name):
    return [int(line.split()[1]) for line in trace.splitlines() if line.startswith(name + " ")]


class Recovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.job = self.root / "shared"
        self.source = self.root / "source.parquet"
        self.stock = duckdb.connect()
        self.addCleanup(self.stock.close)
        self.stock.execute("SET threads=1")
        self.attempts = 0

    def fixture(self, rows=G * 10 + 13, keys=101, every=3, sql=cp.QUERY):
        # Includes a NULL group, an all-NULL sum, skew, both signed extremes and >64-bit sums.
        self.stock.execute(
            f"""COPY (SELECT
            CASE WHEN i%17=0 THEN NULL WHEN i%3=0 THEN -1 ELSE i%{keys} END::BIGINT AS k,
            CASE WHEN i%3=0 OR i%{keys}=1 THEN NULL WHEN i%13=0 THEN (-9223372036854775807-1)::BIGINT
                 ELSE 9223372036854775807::BIGINT END AS v FROM range({int(rows)}) t(i))
            TO ? (FORMAT parquet, ROW_GROUP_SIZE {G})""",
            [str(self.source)],
        )
        self.total = self.stock.execute(
            "SELECT num_row_groups FROM parquet_file_metadata(?)", [str(self.source)]
        ).fetchone()[0]
        self.create(every, sql)

    def create(self, every=3, sql=cp.QUERY):
        cp.create(self.job, self.source, WORKER, every, sql)
        result = self.stock.execute(cp.QUERY, [str(self.source)])
        self.types = [str(col[1]) for col in result.description]
        self.expected = set(result.fetchall())

    def argv(self, action="resume"):
        return [sys.executable, str(CTL), "--worker", str(WORKER), action, str(self.job)]

    def scratch(self):
        self.attempts += 1
        path = self.root / f"pod-{self.attempts}"
        path.mkdir()
        return path

    def run_attempt(self, ok=True, native=False):
        args = [str(WORKER), str(self.job), "--native"] if native else self.argv()
        proc = subprocess.run(
            args,
            cwd=self.scratch(),
            env={**os.environ, "DUCKDB_CP_TRACE": "1"},
            capture_output=True,
            text=True,
            timeout=30,
        )
        if ok:
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.verify_rows(proc.stdout)
        else:
            self.assertNotEqual(proc.returncode, 0, proc.stdout)
        return proc.stderr

    def verify_rows(self, output):
        types, rows = parse(output)
        self.assertEqual(types, self.types)
        self.assertEqual(len(rows), len(self.expected), "duplicate or missing SQL output")
        self.assertEqual(set(rows), self.expected)

    def stopped(self, point):
        directory = self.scratch()
        trace = directory / "stderr"
        stdout = directory / "stdout"
        with trace.open("w") as err, stdout.open("w") as out:
            proc = subprocess.Popen(
                self.argv(),
                cwd=directory,
                stdout=out,
                stderr=err,
                env={**os.environ, "DUCKDB_CP_STOP": point, "DUCKDB_CP_TRACE": "1"},
            )

        def reap():
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=10)

        self.addCleanup(reap)
        deadline = time.monotonic() + 15
        marker = "STOP " + point.replace(":", " ")
        while time.monotonic() < deadline:
            if marker in trace.read_text().splitlines():
                # SIGSTOP follows the write. Wait for the actual stop before sending signals.
                pid, state = os.waitpid(proc.pid, os.WUNTRACED | os.WNOHANG)
                if pid and os.WIFSTOPPED(state):
                    return proc, trace, stdout
            if proc.poll() is not None:
                self.fail(f"worker exited before {point}: {trace.read_text()}")
            time.sleep(0.005)
        self.fail(f"worker failed to reach {point}: {trace.read_text()}")

    def kill(self, proc):
        proc.kill()
        self.assertEqual(proc.wait(timeout=10), -signal.SIGKILL)

    def status(self):
        with contextlib.closing(cp.connect(self.job)) as db:
            return cp.status(db)

    def control(self, pause):
        args = self.argv("checkpoint") + (["--pause"] if pause else [])
        proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        def reap():
            if proc.poll() is None:
                proc.kill()
            proc.communicate()

        self.addCleanup(reap)
        deadline = time.monotonic() + 10
        with contextlib.closing(sqlite3.connect(self.job / "control.sqlite")) as db:
            while not db.execute("SELECT count(*) FROM pending").fetchone()[0]:
                self.assertIsNone(proc.poll())
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.005)
        return proc

    def test_unannounced_kill_of_running_worker(self):
        self.fixture(rows=G * 256 + 1, keys=5001, every=4)
        # No stop barrier. Kill a live, unpaused process as soon as a decoded group is observable.
        with subprocess.Popen(
            self.argv(),
            cwd=self.scratch(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            env={**os.environ, "DUCKDB_CP_TRACE": "1"},
        ) as proc:
            for line in proc.stderr:
                if line.strip() == "decoded 9":
                    self.kill(proc)
                    break
            else:
                self.fail("worker exited before the kill")
        cursor = self.status()["next_row_group"]
        self.assertGreaterEqual(cursor, 8)
        self.assertLess(cursor, self.total)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(cursor, self.total)))

    def test_interrupted_input_ingestion_can_restart(self):
        self.fixture()
        self.job = self.root / "ingest-retry"
        fifo = self.root / "source.fifo"
        os.mkfifo(fifo)
        with subprocess.Popen(
            self.argv("start") + [str(fifo)], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
        ) as proc:
            with fifo.open("wb", buffering=0) as src:
                src.write(b"partial input")
                self.kill(proc)
        self.assertFalse(self.job.exists())
        self.create()
        self.run_attempt()

    def test_mid_group_kill_skips_committed_prefix(self):
        self.fixture()
        proc, trace, _ = self.stopped("mid_group:7")
        self.assertEqual(metrics(trace.read_text(), "decoded"), list(range(8)))
        self.kill(proc)
        self.assertEqual(self.status()["next_row_group"], 6)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(6, self.total)))

    def test_kill_before_first_checkpoint(self):
        self.fixture()
        proc, _, _ = self.stopped("mid_group:1")
        self.kill(proc)
        self.assertEqual(self.status()["generation"], 0)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(self.total)))

    def test_colliding_group_keys_survive_replacement(self):
        self.stock.execute(
            f"""COPY (SELECT CASE i%12 WHEN 0 THEN NULL WHEN 1 THEN -65536
                        WHEN 2 THEN 9223372036854775807 WHEN 3 THEN -1
                        ELSE ((i%12)-4)*65537 END::BIGINT AS k,
                        CASE WHEN i%12=5 THEN NULL ELSE i END AS v FROM range({G * 5}) t(i))
                        TO ? (FORMAT parquet, ROW_GROUP_SIZE {G})""",
            [str(self.source)],
        )
        self.create(every=2)
        proc, _, _ = self.stopped("mid_group:3")
        self.kill(proc)
        self.assertEqual(self.status()["next_row_group"], 2)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), [2, 3, 4])
        self.assertEqual(metrics(self.run_attempt(), "decoded"), [4])

    def test_rollback_interrupted_checkpoint_write(self):
        self.fixture()
        proc, _, _ = self.stopped("write:6")
        self.kill(proc)
        self.assertEqual(self.status()["next_row_group"], 3)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(3, self.total)))

    def test_commit_before_worker_ack_or_exit(self):
        self.fixture()
        proc, _, _ = self.stopped("committed:6")
        self.kill(proc)
        self.assertEqual(self.status()["next_row_group"], 6)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(6, self.total)))

    def test_kill_with_hot_rollback_journal(self):
        # The write injection spills dirty SQLite pages while the transaction is still open.
        self.fixture(rows=G * 72, keys=G * 72, every=16)
        proc, _, _ = self.stopped("write:64")
        journal = self.job / "state.sqlite-journal"
        self.assertGreater(journal.stat().st_size, 512)
        with journal.open("rb") as f:
            self.assertEqual(f.read(8), bytes.fromhex("d9d505f920a163d7"))
        self.kill(proc)
        self.assertEqual(self.status()["next_row_group"], 48)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(48, self.total)))

    def test_final_atomic_and_idempotent(self):
        self.fixture(every=0)
        proc, _, _ = self.stopped(f"output_write:{self.total}")
        self.kill(proc)
        self.assertEqual(self.status()["status"], "running")
        proc, trace, _ = self.stopped(f"output_commit:{self.total}")
        self.assertEqual(metrics(trace.read_text(), "decoded"), list(range(self.total)))
        self.kill(proc)
        published = self.status()
        self.assertEqual(published["status"], "complete")
        self.assertEqual((published["generation"], published["state_bytes"]), (0, 0))
        for _ in range(2):
            self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(self.total)))
            self.assertEqual(self.status(), published)

    def test_pause_ack_and_replace_at_exact_boundary(self):
        self.fixture(every=0)
        proc, trace, out = self.stopped("mid_group:3")
        control = self.control(pause=True)
        proc.send_signal(signal.SIGCONT)
        self.assertEqual(proc.wait(timeout=10), 0, trace.read_text())
        ack, err = control.communicate(timeout=10)
        self.assertEqual(control.returncode, 0, err)
        self.assertIn('"acknowledged_generation": 1', ack)
        self.assertEqual(out.read_text(), "")
        self.assertEqual(self.status()["status"], "paused")
        self.assertEqual(metrics(trace.read_text(), "decoded"), list(range(4)))
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(4, self.total)))

    def test_idle_scan_completes_while_control_queue_is_locked(self):
        self.fixture(every=0)
        proc, trace, output = self.stopped("mid_group:1")
        with contextlib.closing(sqlite3.connect(self.job / "control.sqlite")) as queue:
            queue.execute("BEGIN EXCLUSIVE")
            proc.send_signal(signal.SIGCONT)
            self.assertEqual(proc.wait(timeout=5), 0, trace.read_text())
        self.verify_rows(output.read_text())
        self.assertEqual(metrics(trace.read_text(), "checkpoint"), [])
        self.assertEqual(self.status()["state_bytes"], 0)

    def test_queued_pause_survives_loss_of_notification_before_restart(self):
        self.fixture(every=0)
        with self.assertRaisesRegex(TimeoutError, "remains queued"):
            cp.request(self.job, True, 0)
        (self.job / "control.notify").write_bytes(b"\x00")
        paused = subprocess.run(self.argv(), capture_output=True, text=True, timeout=10)
        self.assertEqual(paused.returncode, 0, paused.stderr)
        self.assertEqual(self.status()["status"], "paused")
        with contextlib.closing(cp.connect(self.job)) as db:
            self.assertEqual(db.execute("SELECT through_id,generation FROM control_ack").fetchall(), [(1, 1)])
        self.run_attempt()
        self.assertEqual(self.status()["generation"], 1)

    def test_uncommitted_notification_does_not_trigger_a_save(self):
        self.fixture(every=0)
        proc, trace, out = self.stopped("mid_group:1")
        with cp.notify_worker(self.job), contextlib.closing(sqlite3.connect(self.job / "control.sqlite")) as queue:
            queue.execute("INSERT INTO pending(pause) VALUES(1)")
            queue.rollback()
        proc.send_signal(signal.SIGCONT)
        self.assertEqual(proc.wait(10), 0, trace.read_text())
        self.verify_rows(out.read_text())
        self.assertEqual(self.status()["generation"], 0)
        self.assertEqual((self.job / "control.notify").read_bytes(), b"\x00")

    def test_sigterm_pauses_even_when_manual_sender_holds_notification_lock(self):
        self.fixture(every=0)
        proc, trace, _ = self.stopped("mid_group:2")
        with cp.notify_worker(self.job):
            proc.terminate()
            proc.send_signal(signal.SIGCONT)
            self.assertEqual(proc.wait(10), 0, trace.read_text())
        self.assertEqual(metrics(trace.read_text(), "pause_durable"), [3])
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(3, self.total)))

    def test_checkpoint_request_continues_and_term_pauses(self):
        self.fixture(every=100)
        proc, trace, out = self.stopped("mid_group:2")
        control = self.control(pause=False)
        proc.send_signal(signal.SIGCONT)
        self.assertEqual(proc.wait(timeout=10), 0, trace.read_text())
        self.assertEqual(control.communicate(timeout=10)[1], "")
        self.assertEqual(control.returncode, 0)
        self.assertEqual(metrics(trace.read_text(), "checkpoint"), [3])
        self.verify_rows(out.read_text())
        self.job = self.root / "term"
        self.create(every=0)
        proc, trace, _ = self.stopped("mid_group:2")
        proc.terminate()
        proc.send_signal(signal.SIGCONT)
        self.assertEqual(proc.wait(timeout=10), 0, trace.read_text())
        self.assertEqual(self.status()["status"], "paused")
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(3, self.total)))

    def test_public_start_status_and_relocated_volume(self):
        self.fixture()
        job = self.root / "command job"
        result = subprocess.run(
            self.argv("start")[:-1] + [str(job), str(self.source)],
            cwd=self.scratch(),
            env={**os.environ, "DUCKDB_CP_TRACE": "1"},
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.verify_rows(result.stdout)
        self.assertGreater(self.total, 8)
        self.assertEqual(metrics(result.stderr, "checkpoint"), [])
        moved = self.root / "another-mount"
        job.rename(moved)
        self.job = moved
        self.source.unlink()
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(self.total)))
        status = subprocess.check_output(self.argv("status"), text=True)
        self.assertIn('"status": "complete"', status)

    def test_shutdown_during_output_saves_the_finished_groups(self):
        self.fixture(rows=G * 5, keys=G * 3, every=0)
        proc, trace, _ = self.stopped("output_rows:2048")
        self.assertEqual(self.status()["generation"], 0)
        proc.terminate()
        proc.send_signal(signal.SIGCONT)
        self.assertEqual(proc.wait(15), 75, trace.read_text())
        saved = self.status()
        self.assertEqual((saved["status"], saved["generation"], saved["next_row_group"]), ("paused", 1, self.total))
        resumed = self.run_attempt()
        self.assertEqual(metrics(resumed, "decoded"), [])
        self.assertEqual(metrics(resumed, "checkpoint"), [])
        self.assertEqual(self.status()["generation"], 1)

    def test_legacy_completed_snapshot_does_not_get_checkpointed_again(self):
        self.fixture(rows=1)
        # The old payload for (NULL, count 1, sum NULL) is one 33-byte record.
        payload = bytes(9) + (1).to_bytes(8, "little") + bytes(16)
        with contextlib.closing(cp.connect(self.job)) as db, db:
            identity = db.execute("SELECT identity FROM job").fetchone()[0]
            checksum = cp.digest(f"{identity}\n1/{self.total}/1\n".encode() + payload)
            db.execute("DROP TABLE query_completion")
            db.execute(
                "UPDATE progress SET generation=1,cursor=?,status='complete',payload=?,checksum=?",
                (self.total, payload, checksum),
            )
        trace = self.run_attempt()
        self.assertEqual(metrics(trace, "decoded"), [])
        self.assertEqual(metrics(trace, "checkpoint"), [])
        self.assertEqual(self.status()["generation"], 1)

    def test_ack_is_durable_if_worker_dies_before_returning(self):
        self.fixture(every=0)
        # Queue the event in advance, then kill while the worker is still inside Publish.
        control = self.control(pause=True)
        proc, _, _ = self.stopped("committed:0")
        self.kill(proc)
        ack, err = control.communicate(timeout=10)
        self.assertEqual(control.returncode, 0, err)
        self.assertIn('"acknowledged_generation": 1', ack)
        self.assertEqual(self.status()["status"], "paused")
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(self.total)))

    def test_failed_checkpoint_transaction_can_retry(self):
        self.fixture()
        with contextlib.closing(cp.connect(self.job)) as db, db:
            db.execute(
                """CREATE TRIGGER simulated_storage_error BEFORE UPDATE ON progress
              WHEN NEW.generation=2 BEGIN SELECT RAISE(ABORT, 'simulated storage error'); END"""
            )
        self.assertIn("simulated storage error", self.run_attempt(ok=False))
        self.assertEqual(self.status()["next_row_group"], 3)
        with contextlib.closing(cp.connect(self.job)) as db, db:
            db.execute("DROP TRIGGER simulated_storage_error")
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(3, self.total)))

    def test_physical_column_order_extreme_keys_and_duplicate_sources(self):
        self.stock.execute(
            """COPY (SELECT i AS extra, (-i)::BIGINT AS v,
            CASE WHEN i%2=0 THEN 9223372036854775807::BIGINT ELSE (-9223372036854775807-1)::BIGINT END AS k
            FROM range(9501) t(i)) TO ? (FORMAT parquet, ROW_GROUP_SIZE 2048)""",
            [str(self.source)],
        )
        self.create(every=1)
        proc, _, _ = self.stopped("mid_group:2")
        self.kill(proc)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), [2, 3, 4])
        with self.assertRaises(FileExistsError):
            cp.create(self.job, self.source, WORKER)
        self.assertEqual(self.status()["status"], "complete")

    def test_wrong_types_and_path_derived_columns(self):
        self.stock.execute("COPY (SELECT 1::INT k, 2::BIGINT v) TO ? (FORMAT parquet)", [str(self.source)])
        self.create()
        self.assertIn("unsupported checkpoint plan", self.run_attempt(ok=False))
        self.source = self.root / "typed.parquet"
        self.job = self.root / "k=123"
        self.fixture()
        self.assertIn("unsupported checkpoint plan", self.run_attempt(ok=False))

    def test_exclusive_worker(self):
        self.fixture()
        proc, _, _ = self.stopped("mid_group:4")
        self.assertIn("job lock", self.run_attempt(ok=False))
        self.kill(proc)
        self.assertEqual(metrics(self.run_attempt(), "restored"), [3])

    def test_seeded_repeated_abrupt_replacements(self):
        self.fixture(rows=G * 28 + 1)
        rng = random.Random(92817)
        cursor = 0
        for _ in range(5):
            group = cursor + rng.randint(3, 5)
            proc, trace, _ = self.stopped(f"mid_group:{group}")
            self.assertEqual(metrics(trace.read_text(), "decoded"), list(range(cursor, group + 1)))
            self.kill(proc)
            cursor = self.status()["next_row_group"]
            self.assertLess(group - cursor, 3)
        self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(cursor, self.total)))

    def test_edge_cases_and_native_baseline(self):
        for name, rows, keys in [
            ("empty", 0, 1),
            ("single", 1, 1),
            ("tail", G + 1, 4),
            ("many", G * 3, G * 3),
        ]:
            with self.subTest(name=name):
                self.job = self.root / name
                self.source = self.root / f"{name}.parquet"
                self.fixture(rows, keys, every=1)
                self.run_attempt(native=True)
                self.run_attempt()
                cursor = self.status()["next_row_group"]
                self.assertEqual(metrics(self.run_attempt(), "decoded"), list(range(cursor, self.total)))

    def test_input_and_manifest_mismatch(self):
        self.fixture()
        proc, _, _ = self.stopped("mid_group:4")
        self.kill(proc)
        # Original source can disappear. The private content-addressed copy is the job input.
        self.source.unlink()
        (data,) = self.job.glob("*.parquet")
        st = data.stat()
        os.utime(data, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
        self.assertIn("modification time", self.run_attempt(ok=False))
        os.utime(data, ns=(st.st_atime_ns, st.st_mtime_ns))
        for field, wrong in [("sql", "SELECT 1"), ("build", "old build"), ("input_hash", "0" * 64)]:
            with contextlib.closing(cp.connect(self.job)) as db, db:
                (original,) = db.execute(f"SELECT {field} FROM job").fetchone()
                db.execute(f"UPDATE job SET {field}=?", [wrong])
            self.assertIn("manifest", self.run_attempt(ok=False))
            with contextlib.closing(cp.connect(self.job)) as db, db:
                db.execute(f"UPDATE job SET {field}=?", [original])
        self.run_attempt()

    def test_rejects_corrupt_state(self):
        self.fixture()
        proc, _, _ = self.stopped("mid_group:4")
        self.kill(proc)
        with contextlib.closing(cp.connect(self.job)) as db, db:
            db.execute("UPDATE progress SET payload=zeroblob(length(payload))")
        self.assertIn("checksum", self.run_attempt(ok=False))
        self.assertEqual(self.status()["next_row_group"], 3)

    def test_rejects_unsupported_bound_plans(self):
        self.fixture()
        for i, sql in enumerate(
            [
                cp.QUERY + " LIMIT 1",
                cp.QUERY.replace("count(*)", "count(v)"),
                cp.QUERY.replace("sum(v)", "sum(distinct v)"),
                cp.QUERY.replace("sum(v)", "sum(k)"),
                cp.QUERY.replace("GROUP BY", "WHERE v>0 GROUP BY"),
                cp.QUERY.replace("sum(v)", "sum(v) FILTER(WHERE k>2)"),
                cp.QUERY.replace("SELECT k,", "SELECT k+1,"),
                cp.QUERY.replace("k, count(*)", "count(*), k"),
                cp.QUERY.replace("GROUP BY k", "GROUP BY GROUPING SETS ((k),())"),
            ]
        ):
            with self.subTest(sql=sql):
                self.job = self.root / f"unsupported{i}"
                self.create(sql=sql)
                self.assertIn("unsupported checkpoint plan", self.run_attempt(ok=False))
                self.assertEqual(self.status()["generation"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
