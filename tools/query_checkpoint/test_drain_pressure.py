"""Drive simultaneous Linux DuckLake drains in separate 1-CPU, 1-GiB Docker cgroups."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import uuid

import checkpoint as cp


def verify_result(worker, job, keys):
    # Independent exact oracle for the two shuffled passes in make_fixture.
    step = 104729
    while math.gcd(step, keys) != 1:
        step += 1
    inv = pow(step, -1, keys)
    seen = bytearray(keys)
    with subprocess.Popen([worker, job], stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        try:
            header = proc.stdout.readline()
            if header != b"BIGINT\tBIGINT\tHUGEINT\n":
                proc.kill()
                proc.wait()
                raise RuntimeError(
                    f"resume produced {header!r}, exit {proc.returncode}: {proc.stderr.read()!r}"
                )
            for line in proc.stdout:
                k, count, total = map(int, line.split())
                assert 0 <= k < keys and not seen[k] and count == 2 and total == 2 * ((k * inv) % keys) + keys
                seen[k] = 1
            if proc.wait() or 0 in seen:
                raise RuntimeError(f"resume failed or omitted keys: {proc.stderr.read().decode()}")
        finally:
            if proc.poll() is None:
                proc.kill()


def wait_for(predicate, seconds, what):
    deadline = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(what)
        time.sleep(0.03)


def inside(source, keys, group_size, scenario, control, deadline):
    worker = str(cp.WORKER)
    job = Path("/state/job")
    groups = keys // group_size
    cp.create_lake(job, source, "main", "facts", cp.WORKER, groups // 2)
    early = scenario == "slow-early"
    target = groups + groups // 2 if early or scenario.endswith("write") else groups + 1
    where = f"write:{target}" if scenario.endswith("write") else f"mid_group:{target - int(early)}"
    journal_bytes = None
    env = {**os.environ, "DUCKDB_CP_STOP": where, "DUCKDB_CP_TRACE": "1"}
    trace = Path("/tmp/drain.trace")
    with trace.open("w") as log, subprocess.Popen(
        [worker, job], stdout=subprocess.DEVNULL, stderr=log, env=env
    ) as proc:
        try:

            def stopped():
                if proc.poll() is not None:
                    raise RuntimeError(trace.read_text()[-2000:])
                return "\nSTOP " + where.replace(":", " ") + "\n" in trace.read_text()

            wait_for(stopped, 420, where)
            _, state = os.waitpid(proc.pid, os.WUNTRACED)
            assert os.WIFSTOPPED(state)
            if early:
                journal = job / "state.sqlite-journal"
                assert not journal.exists()
                proc.send_signal(signal.SIGCONT)
                wait_for(journal.exists, 60, "start of periodic SQLite write")
                proc.send_signal(signal.SIGSTOP)
                _, state = os.waitpid(proc.pid, os.WUNTRACED)
                assert os.WIFSTOPPED(state) and f"checkpoint {target}" not in trace.read_text().splitlines()
                journal_bytes = journal.stat().st_size
            # During a write the rollback journal can already hold an exclusive lock.
            # At both fault points the last committed full generation is at 'groups'.
            filler = job.parent / "test-space-reservation"
            if scenario.startswith("full-"):
                free = os.statvfs(job)
                with filler.open("wb") as f:
                    os.posix_fallocate(f.fileno(), 0, free.f_bavail * free.f_frsize - 64 * 1024)
            (control / (os.environ["ATTEMPT"] + ".ready")).touch()
            wait_for((control / "release").exists, 480, "simultaneous drain barrier")
            start = time.monotonic()
            proc.send_signal(signal.SIGTERM)
            proc.send_signal(signal.SIGCONT)
            killed = False
            committed = None
            while proc.poll() is None:
                lines = trace.read_text().splitlines()
                if any(line.startswith("pause_durable ") for line in lines):
                    committed = committed or time.monotonic()
                if time.monotonic() - start >= deadline:
                    proc.kill()
                    killed = True
                    break
                time.sleep(0.02)
            proc.wait()
            elapsed = time.monotonic() - start
            with closing(cp.connect(job)) as db:
                state = cp.status(db)
            lines = trace.read_text().splitlines()
            if scenario.startswith("full-") and proc.returncode and not killed:
                assert "full" in trace.read_text().lower(), lines[-5:]
                # If the in-flight save fit, 64 KiB is enough for a separate
                # pause acknowledgement. Rewriting the aggregate here fills the disk.
                assert state["next_row_group"] == groups, state
                assert state["status"] == "running"
            elif scenario == "full-group":
                raise AssertionError(f"expected the pause to hit ENOSPC: {state}")
            elif killed:
                assert state["next_row_group"] >= groups and state["status"] in ("running", "paused"), state
            else:
                assert proc.returncode == 0 and state["status"] == "paused", (state, lines[-5:])
                assert state["next_row_group"] == (
                    target if early or scenario.endswith("write") else target + 1
                ), state
                committed = committed or time.monotonic()
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    if scenario.startswith("full-"):
        filler.unlink()
    io_limit = Path("/sys/fs/cgroup/io.max").read_text().strip()
    if scenario.startswith("slow"):
        stats = Path("/sys/fs/cgroup/io.stat").read_text().splitlines()
        assert any(
            line.split()[0] == io_limit.split()[0]
            and any(int(field[7:]) > 0 for field in line.split() if field.startswith("wbytes="))
            for line in stats
        ), "throttle must apply to the actual checkpoint device"
    verify_result(worker, job, keys)
    with closing(cp.connect(job)) as db:
        assert cp.status(db)["status"] == "complete"
    print(
        json.dumps(
            dict(
                scenario=scenario,
                keys=keys,
                group_size=group_size,
                signal_point=f"journal_creation:{target}" if early else where,
                journal_bytes_at_signal=journal_bytes,
                deadline_s=deadline,
                signal_to_exit_s=round(elapsed, 3),
                observed_signal_to_pause_commit_s=round(committed - start, 3) if committed else None,
                deadline_kill=killed,
                durable_next_group=state["next_row_group"],
                durable_status=state["status"],
                verified_result_keys=keys,
                io_max=io_limit,
                disk_full=(proc.returncode != 0 and scenario.startswith("full-") and not killed),
            )
        ),
        flush=True,
    )


def host(args):
    from benchmark_eviction import make_fixture
    import duckdb

    fixtures = {}
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        for keys in set(args.keys):
            source = root / f"lake-{keys}.ducklake"
            make_fixture(source, keys, True, args.group_size)
            with closing(duckdb.connect()) as db:
                db.execute("ATTACH ? AS lake (TYPE DUCKLAKE, READ_ONLY)", [str(source)])
                files = db.execute("SELECT data_file FROM ducklake_list_files('lake','facts')").fetchall()
                assert len(files) == 1
                sizes = db.execute(
                    "SELECT DISTINCT row_group_num_rows FROM parquet_metadata(?)", [files[0][0]]
                ).fetchall()
                assert sizes == [(args.group_size,)], sizes
            fixtures[keys] = source
        for scenario in args.scenarios:
            control = root / scenario
            control.mkdir()
            with ExitStack() as cleanup, ThreadPoolExecutor(len(args.keys)) as pool:
                runs = []
                for i, keys in enumerate(args.keys):
                    name = "qcp-drain-" + uuid.uuid4().hex[:12]
                    # Only the disk-full fixtures mount a fresh loopback filesystem.
                    options = (
                        ["--privileged", "-v", "/scratch"]
                        if scenario.startswith("full-")
                        else ["-v", "/state"]
                    )
                    if scenario.startswith("slow"):
                        options += ["--device-write-bps", f"{args.device}:{args.write_mib}mb"]
                    cmd = [
                        "docker",
                        "run",
                        "--rm",
                        "--init",
                        "--name",
                        name,
                        "--cpus",
                        "1",
                        "--memory",
                        "1g",
                        "--memory-swap",
                        "1g",
                        *options,
                        "-v",
                        f"{root}:{root}:ro",
                        "-v",
                        f"{control}:/control",
                        "-v",
                        f"{Path(__file__).resolve().parent}:/suite:ro",
                        "-e",
                        f"ATTEMPT={i}",
                        "--entrypoint",
                        "python3",
                        args.image,
                        "/suite/test_drain_pressure.py",
                        "--inside",
                        str(fixtures[keys]),
                        str(keys),
                        str(args.group_size),
                        scenario,
                        str(args.deadline),
                    ]
                    runs.append(
                        pool.submit(subprocess.run, cmd, capture_output=True, text=True, timeout=1200)
                    )
                    cleanup.callback(subprocess.run, ["docker", "rm", "-f", name], capture_output=True)
                try:

                    def ready():
                        for run in runs:
                            if run.done():
                                raise RuntimeError(run.result().stderr)
                        return len(list(control.glob("*.ready"))) == len(runs)

                    wait_for(ready, 440, "workers to reach the signal point")
                    (control / "release").touch()
                    results = [run.result() for run in runs]
                    for result in results:
                        if result.returncode:
                            raise RuntimeError(result.stderr)
                        record = json.loads(result.stdout)
                        print(json.dumps({**record, "simultaneous_jobs": len(runs)}), flush=True)
                finally:
                    # Unblock surviving peers if an attempt failed before reaching the barrier.
                    (control / "release").touch(exist_ok=True)
                    cleanup.close()


if __name__ == "__main__":
    if sys.argv[1:2] == ["--inside"]:
        source, keys, group_size, scenario, deadline = sys.argv[2:]
        with ExitStack() as stack:
            if scenario.startswith("full-"):
                backing = Path("/scratch/test-volume.img")
                with backing.open("xb") as file:
                    file.truncate(4 * 33 * int(keys) + 64 * 1024**2)
                subprocess.run(["mkfs.ext4", "-q", "-m", "0", backing], check=True)
                Path("/state").mkdir()
                subprocess.run(["mount", "-o", "loop", backing, "/state"], check=True)
                stack.callback(subprocess.run, ["umount", "/state"], check=True)
            inside(Path(source), int(keys), int(group_size), scenario, Path("/control"), float(deadline))
    else:
        p = argparse.ArgumentParser(description=__doc__)
        p.add_argument("--image", required=True)
        p.add_argument("--device", default="/dev/vda", help="Docker host block device backing /state")
        p.add_argument("--write-mib", type=int, default=8)
        p.add_argument("--group-size", type=int, default=262144)
        p.add_argument("--keys", type=int, nargs="+", default=[3 * 2**20, 4 * 2**20, 3 * 2**20])
        p.add_argument(
            "--scenarios",
            nargs="+",
            choices=[
                "normal-group",
                "normal-write",
                "slow-group",
                "slow-write",
                "slow-early",
                "full-group",
                "full-write",
            ],
            default=[
                "normal-group",
                "normal-write",
                "slow-group",
                "slow-write",
                "slow-early",
                "full-group",
                "full-write",
            ],
        )
        p.add_argument("--deadline", type=float, default=120)
        args = p.parse_args()
        if any(k % (2 * args.group_size) or k < 4 * args.group_size for k in args.keys):
            p.error("keys must be even multiples of group size and at least four groups")
        host(args)
