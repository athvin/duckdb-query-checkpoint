"""Pod entry point for fault injection and timestamped recovery evidence in test_controller."""

import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time


def release_on_term(mark):
    # The test freezes a tiny fixture mid-scan until the worker receives the real pod signal.
    while True:
        for child in Path("/proc").glob("[0-9]*/status"):
            try:
                fields = dict(line.split(":", 1) for line in child.read_text().splitlines() if ":" in line)
                if int(fields["PPid"]) == os.getpid() and int(fields["ShdPnd"], 16) & (
                    1 << (signal.SIGTERM - 1)
                ):
                    mark("worker_term_pending")
                    os.kill(int(fields["Pid"]), signal.SIGCONT)
                    return
            except (OSError, KeyError):
                pass
        time.sleep(0.02)


def interrupt_until_reroute(cp):
    # Exercise actual managed attempts quickly inside the first Pod. Kubernetes
    # handles the terminal exit and schedules the replacement on a second node.
    for attempt in range(10):
        with subprocess.Popen(
            [sys.executable, cp.__file__, *sys.argv[1:]],
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
            env={**os.environ, "DUCKDB_CP_STOP": "mid_group:6"},
        ) as worker:
            try:
                for line in worker.stderr:
                    if line.startswith("STOP mid_group 6"):
                        os.killpg(worker.pid, signal.SIGKILL)
                        break
                code = worker.wait(timeout=30)
            finally:
                if worker.poll() is None:
                    os.killpg(worker.pid, signal.SIGKILL)
                    worker.wait()
        if code == 78:
            return code
        if code != -signal.SIGKILL:
            raise RuntimeError(f"unexpected attempt exit {code}")
    raise RuntimeError("interrupted job did not request on-demand capacity")


def main():
    sys.path.insert(0, "/opt/query_checkpoint")
    import checkpoint as cp

    root = Path("/checkpoint")
    case = os.environ["CASE"]
    if case == "stable-fallback":
        if os.environ.get("CHECKPOINT_STABLE_CAPACITY") == "1":
            cp.main()
        else:
            sys.exit(interrupt_until_reroute(cp))
        return
    with (root / (case + "-" + os.environ["HOSTNAME"] + ".trace")).open("xb", buffering=0) as trace:

        def mark(label):
            trace.write(f"{label} {time.time_ns()}\n".encode())

        try:
            (root / (case + ".first")).touch(exist_ok=False)
            first = True
        except FileExistsError:
            first = False
        if first:
            (root / (case + ".pid")).write_text(str(os.getpid()))
            if case == "pin":
                # The cold exporter runs in its own process group. Freeze that
                # process while the real catalog copy is still unpublished.
                original_popen = subprocess.Popen
                injected = """import hashlib,os,signal,sys
sys.path.insert(0,'/opt/query_checkpoint')
import checkpoint
from pathlib import Path
digest=hashlib.file_digest
def during_pin(file,*args):
    if Path(file.name).name=='snapshot.ducklake':
        print('STOP pin',file=sys.stderr,flush=True)
        os.kill(os.getpid(),signal.SIGSTOP)
    return digest(file,*args)
hashlib.file_digest=during_pin
checkpoint.main()
"""

                def pin_process(argv, **kwargs):
                    if "prepare-ducklake" in argv:
                        argv = [sys.executable, "-c", injected, *argv[2:]]
                    return original_popen(argv, **kwargs)

                subprocess.Popen = pin_process
            elif case == "published":
                sync_dir = cp.sync_dir

                def after_rename(directory):
                    sync_dir(directory)
                    if (directory / "result.tsv").exists():
                        mark("STOP published")
                        os.kill(os.getpid(), signal.SIGSTOP)

                cp.sync_dir = after_rename
            else:
                os.environ["DUCKDB_CP_STOP"] = (
                    f"output_commit:{os.environ['FINAL_CURSOR']}" if case == "final" else "mid_group:6"
                )
            if case in ("term", "evict", "spot", "consolidation"):
                threading.Thread(target=release_on_term, args=(mark,), daemon=True).start()

        reader, writer = os.pipe()
        previous = os.dup(2)

        def collect():
            with os.fdopen(reader, "rb") as lines:
                for line in lines:
                    trace.write(line)
                    if line.startswith((b"checkpoint ", b"restored ", b"decoded ")):
                        mark("observed_" + line.decode().strip().replace(" ", "_"))

        logger = threading.Thread(target=collect)
        logger.start()
        os.dup2(writer, 2)
        os.close(writer)
        mark("attempt_started")
        try:
            cp.main()
        except SystemExit as exc:
            mark("attempt_exit_" + str(exc.code))
            raise
        finally:
            os.dup2(previous, 2)
            os.close(previous)
            logger.join()


if __name__ == "__main__":
    main()
