"""Exercise real Kubernetes Job retries against one DuckLake snapshot and one PVC."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import subprocess
import tempfile
import time
import uuid

import duckdb

from kind_smoke import command
from kubernetes_job import supervise

MOUNT = "/checkpoint"
DRIVER = Path(__file__).with_name("controller_attempt.py").read_text()


def seed(directory):
    catalog = directory / "warehouse.duckdb"
    data = directory / "objects"
    with closing(duckdb.connect()) as con:
        con.execute("SET threads=1")
        con.execute(f"ATTACH 'ducklake:{catalog}' AS lake (DATA_PATH '{data}')")
        con.execute("CREATE TABLE lake.facts(k BIGINT,v BIGINT)")
        con.execute("CALL lake.set_option('parquet_row_group_size','4096',table_name=>'facts')")
        con.execute("CALL lake.set_option('data_inlining_row_limit',0,table_name=>'facts')")
        con.execute(
            "INSERT INTO lake.facts SELECT CASE WHEN i%11>0 THEN i%101 END, CASE WHEN i%13>0 THEN -i END FROM range(49169) t(i)"
        )
        snapshot = con.execute("SELECT * FROM ducklake_current_snapshot('lake')").fetchone()[0]
        golden = con.execute("SELECT k,count(*),sum(v) FROM lake.facts GROUP BY k")
        header = "\t".join(str(c[1]) for c in golden.description)
        rows = sorted("\t".join("NULL" if v is None else str(v) for v in row) for row in golden.fetchall())
        con.execute("INSERT INTO lake.facts VALUES (9999,1234)")
    # Relocate the synthetic fixture to its stable mount path inside the pods.
    with closing(duckdb.connect(str(catalog))) as con:
        con.execute(
            "UPDATE ducklake_metadata SET value=? WHERE key='data_path' AND scope IS NULL",
            [MOUNT + "/objects/"],
        )
    return snapshot, header, rows


def until(fn, seconds, description):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(0.35)
    raise TimeoutError(description)


def suite(args, kube, directory, kind_cluster=None):
    ns = "qcp-test-" + uuid.uuid4().hex[:10]

    def k(*cmd, stdin=None, timeout=180):
        return command("kubectl", *kube, "-n", ns, *cmd, stdin=stdin, timeout=timeout)

    def create(resource):
        return k("create", "-f", "-", stdin=json.dumps(resource))

    def pods(case):
        return json.loads(k("get", "pods", "-l", "job-name=" + case, "-o", "json"))["items"]

    storage = {
        "accessModes": ["ReadWriteOnce"],
        "storageClassName": args.storage_class,
        "resources": {"requests": {"storage": "1Gi"}},
    }
    if kind_cluster:
        storage.update(storageClassName="", volumeName=ns)
        create(
            dict(
                apiVersion="v1",
                kind="PersistentVolume",
                metadata={"name": ns},
                spec={
                    "accessModes": ["ReadWriteOnce"],
                    "storageClassName": "",
                    "capacity": {"storage": "1Gi"},
                    "claimRef": {"namespace": ns, "name": "checkpoint"},
                    "hostPath": {"path": "/qcp-shared", "type": "Directory"},
                },
            )
        )
    k("create", "namespace", ns)
    try:
        create(
            dict(apiVersion="v1", kind="PersistentVolumeClaim", metadata={"name": "checkpoint"}, spec=storage)
        )
        template = {
            "restartPolicy": "Never",
            "terminationGracePeriodSeconds": args.grace_seconds,
            "volumes": [{"name": "state", "persistentVolumeClaim": {"claimName": "checkpoint"}}],
        }
        container = {
            "name": "worker",
            "image": args.image,
            "imagePullPolicy": "Never" if kind_cluster else "IfNotPresent",
            "volumeMounts": [{"name": "state", "mountPath": MOUNT}],
        }
        if args.node_pool:
            template["nodeSelector"] = {"karpenter.sh/nodepool": args.node_pool}
            template["tolerations"] = [
                {
                    "key": "karpenter.sh/nodepool",
                    "operator": "Equal",
                    "value": args.node_pool,
                    "effect": "NoSchedule",
                }
            ]

        def access():
            create(
                dict(
                    apiVersion="v1",
                    kind="Pod",
                    metadata={"name": "volume-access"},
                    spec={
                        **template,
                        "terminationGracePeriodSeconds": 1,
                        "containers": [{**container, "command": ["sleep", "infinity"]}],
                    },
                )
            )
            k("wait", "--for=condition=Ready", "pod/volume-access", "--timeout=300s", timeout=310)

        fixture = directory / ("volume" if kind_cluster else "fixture")
        fixture.mkdir(exist_ok=True)
        snapshot, header, rows = seed(fixture)
        if not kind_cluster:
            access()
            k("cp", str(fixture) + "/.", "volume-access:" + MOUNT)
            k("delete", "pod", "volume-access", "--wait=true", "--timeout=120s")
        # DuckLake can include an empty inline reader in the physical file list.
        # Use the real end cursor from an uninterrupted scan on this image.
        baseline = ["/checkpoint/baseline", MOUNT + "/warehouse.duckdb", "facts", "--snapshot", str(snapshot)]
        probe = (
            "import json,sys;sys.path.insert(0,'/opt/query_checkpoint');import checkpoint as cp;"
            "from pathlib import Path;from subprocess import run,check_output;"
            "token=check_output([sys.executable,cp.__file__,'identify-ducklake',*sys.argv[2:]],text=True).strip();"
            "run([sys.executable,cp.__file__,'run-ducklake',*sys.argv[1:],'--every','4','--submission-sha256',token],check=True);"
            "print(json.dumps(dict(cp.status(cp.connect(Path(sys.argv[1]))),token=token)))"
        )
        create(
            dict(
                apiVersion="batch/v1",
                kind="Job",
                metadata={"name": "baseline"},
                spec={
                    "backoffLimit": 0,
                    "template": {
                        "spec": {
                            **template,
                            "containers": [
                                {**container, "command": ["python3", "-c", probe], "args": baseline}
                            ],
                        }
                    },
                },
            )
        )
        k("wait", "--for=condition=complete", "job/baseline", "--timeout=300s", timeout=310)
        complete = json.loads(k("logs", "job/baseline"))
        assert complete["status"] == "complete" and complete["snapshot"] == snapshot
        final_cursor = complete["completed_cursor"]
        last_checkpoint = (complete["next_file"] << 32) + complete["next_row_group"]
        for case in args.cases:
            location = MOUNT + "/" + case
            spec = {
                **template,
                "shareProcessNamespace": True,
                "containers": [
                    {
                        **container,
                        "command": ["python3", "-c", DRIVER],
                        "args": [
                            "run-ducklake",
                            location,
                            MOUNT + "/warehouse.duckdb",
                            "facts",
                            "--snapshot",
                            str(snapshot),
                            "--every",
                            "4",
                            "--submission-sha256",
                            complete["token"],
                        ],
                        "env": [
                            {"name": "CASE", "value": case},
                            {"name": "FINAL_CURSOR", "value": str(final_cursor)},
                            {"name": "DUCKDB_CP_TRACE", "value": "1"},
                        ],
                        "resources": {"limits": {"cpu": "1", "memory": "1Gi"}},
                    }
                ],
            }
            if case == "stable-fallback":
                primary_pool = "qcp-test-spot" if kind_cluster else args.node_pool
                stable_pool = "qcp-test-stable" if kind_cluster else args.stable_pool
                if kind_cluster:
                    for suffix, pool, capacity in (
                        ("-worker", primary_pool, "spot"),
                        ("-worker2", stable_pool, "on-demand"),
                    ):
                        k(
                            "label",
                            "node",
                            kind_cluster + suffix,
                            "karpenter.sh/nodepool=" + pool,
                            "karpenter.sh/capacity-type=" + capacity,
                        )
                spec["nodeSelector"] = {
                    "karpenter.sh/nodepool": primary_pool,
                    "karpenter.sh/capacity-type": "spot",
                }
                manifest = dict(
                    apiVersion="batch/v1",
                    kind="Job",
                    metadata={"name": case},
                    spec={"template": {"spec": spec}},
                )

                def invoke(command, body):
                    return subprocess.run(
                        ["kubectl", *kube, "-n", ns, *command],
                        input=json.dumps(body) if body else None,
                        capture_output=True,
                        text=True,
                        timeout=60,
                    )

                for _ in range(2):
                    assert supervise(manifest, stable_pool, invoke, args.timeout) == case + "-stable"
                (original,) = pods(case)
                (replacement,) = pods(case + "-stable")
                primary = original["spec"]["nodeName"]
                stable = replacement["spec"]["nodeName"]
                assert primary != stable
                labels = json.loads(k("get", "node", stable, "-o", "json"))["metadata"]["labels"]
                assert (labels["karpenter.sh/nodepool"], labels["karpenter.sh/capacity-type"]) == (
                    stable_pool,
                    "on-demand",
                )
                assert original["status"]["containerStatuses"][0]["state"]["terminated"]["exitCode"] == 78
                if kind_cluster:
                    actual = (fixture / case / "result.tsv").read_text().splitlines()
                else:
                    access()
                    actual = k(
                        "exec", "volume-access", "--", "cat", MOUNT + "/" + case + "/result.tsv"
                    ).splitlines()
                    k("delete", "pod", "volume-access", "--wait=true", "--timeout=120s")
                assert actual[0] == header and sorted(actual[1:]) == rows
                print(
                    json.dumps(
                        dict(
                            case=case,
                            original_node=primary,
                            replacement_node=stable,
                            result_groups=len(rows),
                            primary_exit=78,
                            snapshot=snapshot,
                        )
                    ),
                    flush=True,
                )
                continue
            create(
                dict(
                    apiVersion="batch/v1",
                    kind="Job",
                    metadata={"name": case},
                    spec={"backoffLimit": 4, "template": {"spec": spec}},
                )
            )

            def running():
                return next((p for p in pods(case) if p["status"]["phase"] == "Running"), None)

            original = until(running, 300, "original worker")
            name = original["metadata"]["name"]
            node = original["spec"]["nodeName"]

            def trace():
                if kind_cluster:
                    path = fixture / f"{case}-{name}.trace"
                    return path.read_text() if path.exists() else ""
                return k(
                    "exec",
                    name,
                    "--",
                    "sh",
                    "-c",
                    'cat "/checkpoint/$CASE-$HOSTNAME.trace" 2>/dev/null || true',
                )

            until(lambda: "STOP " in trace(), 90, "original fault boundary")
            original_trace = trace()
            if case in ("mid", "term", "evict", "spot", "consolidation", "abrupt", "kind-node-loss"):
                assert "checkpoint 4\n" in original_trace and "STOP mid_group 6" in original_trace
            elif case == "final":
                assert f"STOP output_commit {final_cursor}" in original_trace
            start = time.time()
            node_finished_utc = None
            if case == "term":
                # Keep the pod object: the Job must retry even when the worker had time to pause.
                k("exec", name, "--", "sh", "-c", 'kill -TERM "$(cat /checkpoint/term.pid)"')
            elif case == "evict":
                k(
                    "create",
                    "--raw",
                    f"/api/v1/namespaces/{ns}/pods/{name}/eviction",
                    "-f",
                    "-",
                    stdin=json.dumps(
                        {
                            "apiVersion": "policy/v1",
                            "kind": "Eviction",
                            "metadata": {"name": name, "namespace": ns},
                        }
                    ),
                )
            elif case == "kind-node-loss":
                assert kind_cluster and node in (kind_cluster + "-worker", kind_cluster + "-worker2")
                killed = subprocess.run(["docker", "kill", node], capture_output=True, text=True, timeout=90)
                # Docker's exit notification can lag SIGKILL while the host is under I/O pressure.
                until(
                    lambda: command("docker", "inspect", "--format", "{{.State.Running}}", node).strip()
                    == "false",
                    180,
                    "kind node still running after SIGKILL: " + killed.stderr,
                )
                node_finished_utc = command(
                    "docker", "inspect", "--format", "{{.State.FinishedAt}}", node
                ).strip()
                # kind has no cloud controller to remove the dead VM's Node object.
                k("delete", "node", node, "--wait=false")
            elif case in ("spot", "consolidation", "abrupt"):
                provider = k("get", "node", node, "-o", "jsonpath={.spec.providerID}")
                print(
                    json.dumps(
                        dict(awaiting_disruption=case, namespace=ns, pod=name, node=node, provider=provider)
                    ),
                    flush=True,
                )
            else:
                k("delete", "pod", name, "--grace-period=0", "--force", "--wait=false")
            try:
                k(
                    "wait",
                    "--for=condition=complete",
                    "job/" + case,
                    f"--timeout={args.timeout}s",
                    timeout=args.timeout + 10,
                )
            except Exception:
                print(k("get", "pods", "-o", "wide"), flush=True)
                raise
            winners = [p for p in pods(case) if p["status"]["phase"] == "Succeeded"]
            assert len(winners) == 1 and winners[0]["metadata"]["uid"] != original["metadata"]["uid"], winners
            replacement = winners[0]
            if case in ("spot", "consolidation", "abrupt", "kind-node-loss"):
                assert replacement["spec"]["nodeName"] != node
            if not kind_cluster:
                access()

            def read(path):
                if kind_cluster:
                    return (fixture / path).read_text()
                return k("exec", "volume-access", "--", "cat", MOUNT + "/" + path)

            output = read(case + "/result.tsv").splitlines()
            assert output[0] == header and sorted(output[1:]) == rows
            retry_trace = read(case + "-" + replacement["metadata"]["name"] + ".trace")
            restored = {
                "pin": 0,
                "mid": 4,
                "term": 7,
                "evict": 7,
                "final": last_checkpoint,
                "spot": 7,
                "consolidation": 7,
                "abrupt": 4,
                "kind-node-loss": 4,
            }.get(case)
            if restored is not None:
                assert f"restored {restored}" in retry_trace.splitlines(), retry_trace
            if case == "published":
                assert "restored " not in retry_trace
            first_log = read(case + "-" + name + ".trace")
            if case in ("term", "evict", "spot", "consolidation"):
                assert (
                    "worker_term_pending" in first_log
                    and "checkpoint 7\n" in first_log
                    and "attempt_exit_75" in first_log
                ), first_log

            def observed(log, label):
                return next(
                    (int(line.split()[-1]) for line in log.splitlines() if line.startswith(label + " ")),
                    None,
                )

            pause_commit = observed(first_log, "observed_checkpoint_7")
            term = observed(first_log, "worker_term_pending")
            if term:
                assert pause_commit and pause_commit >= term

            # Repeat after success and prove that the published file was not replaced or appended.
            def identity():
                if kind_cluster:
                    st = (fixture / case / "result.tsv").stat()
                    return st.st_ino, st.st_size, st.st_mtime_ns
                return k("exec", "volume-access", "--", "stat", "-c", "%i %s %y", location + "/result.tsv")

            before = identity()
            if kind_cluster:
                create(
                    dict(
                        apiVersion="batch/v1",
                        kind="Job",
                        metadata={"name": case + "-retry"},
                        spec={"backoffLimit": 0, "template": {"spec": spec}},
                    )
                )
                k("wait", "--for=condition=complete", "job/" + case + "-retry", "--timeout=120s")
            else:
                k(
                    "exec",
                    "volume-access",
                    "--",
                    "python3",
                    "/opt/query_checkpoint/checkpoint.py",
                    *spec["containers"][0]["args"],
                )
            assert identity() == before
            print(
                json.dumps(
                    dict(
                        case=case,
                        original=name,
                        replacement=replacement["metadata"]["name"],
                        original_node=node,
                        replacement_node=replacement["spec"]["nodeName"],
                        node_finished_utc=node_finished_utc,
                        durable_cursor=restored,
                        result_groups=len(rows),
                        snapshot=snapshot,
                        term_observed_unix_ns=term,
                        pause_commit_observed_unix_ns=pause_commit,
                        replacement_start_unix_ns=observed(retry_trace, "attempt_started"),
                        replacement_first_group_unix_ns=observed(retry_trace, f"observed_decoded_{restored}"),
                        seconds_until_verified=round(time.time() - start, 2),
                    )
                ),
                flush=True,
            )
            if not kind_cluster:
                k("delete", "pod", "volume-access", "--wait=true", "--timeout=120s")
    finally:
        k("delete", "namespace", ns, "--wait=false")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--image", required=True)
    p.add_argument("--grace-seconds", type=int, default=120)
    p.add_argument("--node-image")
    p.add_argument("--context", help="existing staging cluster; uses a unique test namespace")
    p.add_argument("--node-pool", help="dedicated disposable staging Karpenter pool")
    p.add_argument("--stable-pool", help="dedicated on-demand Karpenter pool for the staging fallback test")
    p.add_argument("--storage-class")
    p.add_argument("--timeout", type=int, default=600)
    p.add_argument(
        "--cases",
        nargs="+",
        choices=[
            "pin",
            "mid",
            "term",
            "evict",
            "final",
            "published",
            "stable-fallback",
            "kind-node-loss",
            "spot",
            "consolidation",
            "abrupt",
        ],
        default=["pin", "mid", "term", "evict", "final", "published", "stable-fallback", "kind-node-loss"],
    )
    args = p.parse_args()
    if (
        args.context
        and "stable-fallback" in args.cases
        and (not args.stable_pool or args.stable_pool == args.node_pool)
    ):
        p.error("staging fallback requires a distinct on-demand --stable-pool")
    if "kind-node-loss" in args.cases and args.context:
        p.error("kind-node-loss requires the disposable local cluster")
    live = {"spot", "consolidation", "abrupt"}.intersection(args.cases)
    if (args.context and not (args.node_pool and args.storage_class)) or (live and not args.context):
        p.error(
            "staging requires an explicit context, node pool and storage class; live disruptions require staging"
        )
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        if args.context:
            suite(args, ["--context", args.context], root)
        else:
            cluster = "qcp-" + uuid.uuid4().hex[:10]
            shared = root / "volume"
            shared.mkdir()
            config = root / "kind.json"
            config.write_text(
                json.dumps(
                    {
                        "kind": "Cluster",
                        "apiVersion": "kind.x-k8s.io/v1alpha4",
                        "nodes": [
                            {
                                "role": role,
                                "extraMounts": [{"hostPath": str(shared), "containerPath": "/qcp-shared"}],
                            }
                            for role in (
                                ["control-plane", "worker", "worker"]
                                if {"kind-node-loss", "stable-fallback"}.intersection(args.cases)
                                else ["control-plane", "worker"]
                            )
                        ],
                    }
                )
            )
            kubeconfig = str(root / "kubeconfig")
            try:
                command(
                    "kind",
                    "create",
                    "cluster",
                    "--name",
                    cluster,
                    "--kubeconfig",
                    kubeconfig,
                    "--config",
                    config,
                    *(["--image", args.node_image] if args.node_image else []),
                    "--wait",
                    "150s",
                    timeout=360,
                )
                command("kind", "load", "docker-image", args.image, "--name", cluster, timeout=300)
                suite(args, ["--kubeconfig", kubeconfig], root, cluster)
            finally:
                delete = ["kind", "delete", "cluster", "--name", cluster, "--kubeconfig", kubeconfig]
                until(
                    lambda: subprocess.run(delete, capture_output=True, timeout=180).returncode == 0,
                    240,
                    "kind cleanup for " + cluster,
                )
