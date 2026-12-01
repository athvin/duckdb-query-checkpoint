"""Check the physical grouping operator selected for the actual worker query."""

from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import duckdb
import checkpoint as cp


def operator_names(profile):
    for operator in profile:
        yield operator["name"]
        yield from operator_names(operator.get("children", []))


class NativeGroupBy(unittest.TestCase):
    def check_plan(self, root, job, expected=None):
        profile = root / "profile.json"
        ordinary_group_by = None
        for native in (True, False):
            command = [str(cp.WORKER.resolve()), str(job)]
            if native:
                command.append("--native")
            result = subprocess.run(
                command,
                env={**os.environ, "DUCKDB_CP_PROFILE": str(profile)},
                capture_output=True,
                text=True,
                check=True,
                timeout=30,
            )
            operators = list(operator_names(json.loads(profile.read_text())["operator"]))
            profile.unlink()
            aggregates = [op for op in operators if op in ("HASH_GROUP_BY", "PERFECT_HASH_GROUP_BY")]
            self.assertEqual(len(aggregates), 1, operators)
            if native:
                ordinary_group_by = aggregates[0]
                ordinary_result = sorted(result.stdout.splitlines())
                if expected:
                    self.assertEqual(ordinary_group_by, expected)
            else:
                self.assertEqual(aggregates[0], ordinary_group_by)
                self.assertIn("CHECKPOINT_SCAN", operators)
                self.assertEqual(sorted(result.stdout.splitlines()), ordinary_result)

    def test_parquet_native_aggregate_selection(self):
        for key, expected in [("i%32", "PERFECT_HASH_GROUP_BY"), ("i*1000000", "HASH_GROUP_BY")]:
            with self.subTest(key=key), tempfile.TemporaryDirectory() as tmp, closing(
                duckdb.connect()
            ) as con:
                root = Path(tmp)
                source = root / "input.parquet"
                con.execute(
                    f"COPY (SELECT {key} AS k, i AS v FROM range(20000) t(i)) TO ? (FORMAT parquet)",
                    [str(source)],
                )
                job = root / "job"
                cp.create(job, source, cp.WORKER, 0)
                self.check_plan(root, job, expected)

    def test_ducklake_matches_native_plan_on_pinned_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp, closing(duckdb.connect()) as con:
            root = Path(tmp)
            con.execute("ATTACH ? AS lake", ["ducklake:" + str(root / "warehouse.ducklake")])
            con.execute("CREATE TABLE lake.facts(k BIGINT, v BIGINT)")
            con.execute("INSERT INTO lake.facts SELECT i%32, i FROM range(20000) t(i)")
            job = root / "job"
            cp.prepare_ducklake(
                con,
                job,
                "facts",
                sql="SELECT k, count(*), sum(v) FROM lake.main.facts GROUP BY k",
                worker=cp.WORKER,
                cadence=0,
            )
            self.check_plan(root, job)
