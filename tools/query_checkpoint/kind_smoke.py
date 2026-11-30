"""Force-delete a running pod and verify query recovery on another node in a disposable local kind cluster."""

import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import time
import uuid
from contextlib import closing

import duckdb


def command(*args, stdin=None, timeout=180):
    p = subprocess.run(args, text=True, input=stdin, capture_output=True, timeout=timeout)
    if p.returncode:
        raise RuntimeError(f"{' '.join(map(str,args))}\n{p.stderr}\n{p.stdout}")
    return p.stdout


def verify(image, node_image, shared_parent, ducklake=False):
    cluster = "qcp-" + uuid.uuid4().hex[:10]
    with tempfile.TemporaryDirectory(dir=shared_parent) as tmp:
        work = Path(tmp).resolve()
        volume = work / "shared"
        volume.mkdir()
        with closing(duckdb.connect()) as con:
            con.execute("SET threads=1")
            file = str(volume / "source.parquet")
            con.execute(
                """COPY (SELECT CASE WHEN i%17=0 THEN NULL ELSE i%67 END AS k,
                           CASE WHEN i%5=0 THEN NULL ELSE i-1000 END AS v FROM range(49169) t(i))
                           TO ? (FORMAT parquet, ROW_GROUP_SIZE 4096)""",
                [file],
            )
            if ducklake:
                catalog = volume / "lake.duckdb"
                attach = "ATTACH 'ducklake:" + str(catalog).replace("'", "''") + "' AS lake"
                con.execute(attach)
                con.execute("CREATE TABLE lake.facts(k BIGINT, v BIGINT)")
                con.execute("CALL lake.set_option('parquet_row_group_size','4096',table_name=>'facts')")
                con.execute("CALL lake.set_option('data_inlining_row_limit',0,table_name=>'facts')")
                for _ in range(2):
                    con.execute("INSERT INTO lake.facts SELECT * FROM read_parquet(?)", [file])
                con.execute("DELETE FROM lake.facts WHERE k=17")
                files = con.execute(
                    "SELECT data_file FROM ducklake_list_files('lake','facts') ORDER BY data_file"
                ).fetchall()
                units = [
                    (i << 32) + n
                    for i, (path,) in enumerate(files)
                    for n in range(
                        con.execute("SELECT num_row_groups FROM parquet_file_metadata(?)", [path]).fetchone()[
                            0
                        ]
                    )
                ]
                golden = con.execute("SELECT k,count(*),sum(v) FROM lake.facts GROUP BY k")
            else:
                total = con.execute("SELECT num_row_groups FROM parquet_file_metadata(?)", [file]).fetchone()[
                    0
                ]
                units = list(range(total))
                golden = con.execute("SELECT k,count(*),sum(v) FROM read_parquet(?) GROUP BY k", [file])
            header = "\t".join(str(col[1]) for col in golden.description)
            rows = sorted(
                "\t".join("NULL" if x is None else str(x) for x in row) for row in golden.fetchall()
            )

        pod_volume = str(volume) if ducklake else "/volume"
        job = pod_volume + "/job"
        start = (
            ["start-ducklake", job, str(catalog), "facts"]
            if ducklake
            else ["start", job, "/volume/source.parquet"]
        )
        mount = {"hostPath": str(volume), "containerPath": "/checkpoint-shared"}
        config = {
            "kind": "Cluster",
            "apiVersion": "kind.x-k8s.io/v1alpha4",
            "nodes": [{"role": role, "extraMounts": [mount]} for role in ("control-plane", "worker")],
        }
        cfg = work / "cluster.json"
        cfg.write_text(json.dumps(config))
        kubeconfig = str(work / "kubeconfig")

        def kubectl(*args, stdin=None):
            return command("kubectl", "--kubeconfig", kubeconfig, *args, stdin=stdin)

        def submit(name, node, action, stop=None):
            env = [{"name": "DUCKDB_CP_TRACE", "value": "1"}]
            if stop:
                env.append({"name": "DUCKDB_CP_STOP", "value": stop})
            container = {
                "name": name,
                "image": image,
                "imagePullPolicy": "Never",
                "args": action,
                "env": env,
                "volumeMounts": [{"name": "state", "mountPath": pod_volume}],
            }
            if ducklake:
                container["resources"] = {"limits": {"cpu": "1", "memory": "1Gi"}}
            spec = {
                "nodeName": node,
                # The sandbox init owns PID 1. The worker must be stoppable by its test-only SIGSTOP.
                "shareProcessNamespace": True,
                "restartPolicy": "Never",
                "terminationGracePeriodSeconds": 1,
                "tolerations": [{"operator": "Exists"}],
                "containers": [container],
                "volumes": [{"name": "state", "persistentVolumeClaim": {"claimName": "checkpoint"}}],
            }
            kubectl(
                "create",
                "-f",
                "-",
                stdin=json.dumps(
                    {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name}, "spec": spec}
                ),
            )

        def decoded(log):
            return [int(line.split()[1]) for line in log.splitlines() if line.startswith("decoded ")]

        options = ["--image", node_image] if node_image else []
        try:
            print(f"Creating isolated kind cluster {cluster}", flush=True)
            command(
                "kind",
                "create",
                "cluster",
                "--name",
                cluster,
                "--config",
                str(cfg),
                "--kubeconfig",
                kubeconfig,
                "--wait",
                "150s",
                *options,
                timeout=360,
            )
            command("kind", "load", "docker-image", image, "--name", cluster, timeout=300)
            # Both Linux nodes bind the same test directory. A production driver must supply equivalent locking.
            pv = {
                "apiVersion": "v1",
                "kind": "PersistentVolume",
                "metadata": {"name": "checkpoint"},
                "spec": {
                    "accessModes": ["ReadWriteMany"],
                    "capacity": {"storage": "1Gi"},
                    "storageClassName": "",
                    "hostPath": {"path": "/checkpoint-shared", "type": "Directory"},
                },
            }
            pvc = {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": {"name": "checkpoint"},
                "spec": {
                    "accessModes": ["ReadWriteMany"],
                    "storageClassName": "",
                    "volumeName": "checkpoint",
                    "resources": {"requests": {"storage": "1Gi"}},
                },
            }
            kubectl(
                "create",
                "-f",
                "-",
                stdin=json.dumps({"kind": "List", "apiVersion": "v1", "items": [pv, pvc]}),
            )
            first_node, second_node = cluster + "-worker", cluster + "-control-plane"
            submit(
                "original",
                first_node,
                [*start, "--every", "4"],
                "mid_group:6",
            )
            kubectl("wait", "--for=condition=Ready", "pod/original", "--timeout=120s")
            deadline = time.monotonic() + 30
            while True:
                old_log = kubectl("logs", "original")
                if "STOP mid_group 6" in old_log:
                    break
                if time.monotonic() > deadline:
                    raise RuntimeError(old_log)
                time.sleep(0.1)
            if decoded(old_log) != list(range(7)):
                raise AssertionError(old_log)
            kubectl("delete", "pod", "original", "--grace-period=0", "--force")
            # API deletion can precede runtime termination. Wait for the original container to disappear.
            deadline = time.monotonic() + 60
            while command("docker", "exec", first_node, "crictl", "ps", "-q", "--name", "^original$").strip():
                if time.monotonic() > deadline:
                    raise RuntimeError("original container still running")
                time.sleep(0.2)
            if ducklake:
                with closing(duckdb.connect()) as con:
                    con.execute(attach)
                    con.execute("INSERT INTO lake.facts VALUES (999,42)")
            submit("replacement", second_node, ["resume", job])
            deadline = time.monotonic() + 120
            while True:
                phase = kubectl("get", "pod/replacement", "-o", "jsonpath={.status.phase}")
                if phase == "Succeeded":
                    break
                if phase == "Failed" or time.monotonic() > deadline:
                    raise RuntimeError(
                        kubectl("describe", "pod/replacement") + kubectl("logs", "replacement")
                    )
                time.sleep(0.25)
            log = kubectl("logs", "replacement")
            if decoded(log) != units[4:] or "restored 4" not in log.splitlines():
                raise AssertionError(log)
            result = log.splitlines()[log.splitlines().index(header) + 1 :]
            if sorted(result) != rows:
                raise AssertionError("replacement SQL result differs from stock DuckDB")
            print(
                json.dumps(
                    {
                        "source": "ducklake" if ducklake else "parquet",
                        "original_node": first_node,
                        "replacement_node": second_node,
                        "killed_during_group": 6,
                        "durable_next_group": 4,
                        "replacement_decoded": decoded(log),
                        "verified_groups": len(rows),
                    }
                ),
                flush=True,
            )
        finally:
            command("kind", "delete", "cluster", "--name", cluster, "--kubeconfig", kubeconfig, timeout=180)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="duckdb-query-checkpoint:proof")
    parser.add_argument("--node-image", help="use a locally available kind node image or digest")
    parser.add_argument(
        "--shared-parent",
        type=Path,
        default=Path("/tmp"),
        help="directory available to the Docker host at the same absolute path",
    )
    parser.add_argument(
        "--ducklake",
        action="store_true",
        help="test a pinned DuckLake table with concurrent snapshot history",
    )
    opts = parser.parse_args()
    verify(opts.image, opts.node_image, opts.shared_parent, opts.ducklake)
