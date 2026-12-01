"""Run a prepared DuckLake Job, moving repeated interruptions to on-demand capacity."""

import argparse
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import time

FINGERPRINT = "query-checkpoint.duckdb.org/submission"


def jobs(template, stable_pool):
    primary = copy.deepcopy(template)
    name = primary["metadata"]["name"]
    if primary.get("kind") != "Job" or primary.get("apiVersion") != "batch/v1" or len(name) > 56:
        raise ValueError("expected a named batch/v1 Job with room for the -stable suffix")
    spec = primary["spec"]
    pod = spec["template"]["spec"]
    workers = pod["containers"]
    if (
        len(workers) != 1
        or pod.get("restartPolicy") != "Never"
        or spec.get("parallelism", 1) != 1
        or spec.get("completions", 1) != 1
    ):
        raise ValueError("expected one checkpoint worker and restartPolicy Never")
    if not any("persistentVolumeClaim" in v for v in pod.get("volumes", [])):
        raise ValueError("the job needs a persistent checkpoint volume")
    pod.setdefault("terminationGracePeriodSeconds", 120)
    argv = workers[0].get("args", [])
    if argv[:1] == ["run-ducklake"] and "--pause-budget" not in argv:
        argv.extend(["--pause-budget", str(max(0, min(90, pod["terminationGracePeriodSeconds"] - 5)))])
    rules = spec.setdefault("podFailurePolicy", {}).setdefault("rules", [])
    rules.insert(
        0,
        {
            "action": "FailJob",
            "onExitCodes": {"containerName": workers[0]["name"], "operator": "In", "values": [78]},
        },
    )
    spec.setdefault("backoffLimit", 4)
    stable = copy.deepcopy(primary)
    stable["metadata"]["name"] = name + "-stable"
    fallback = stable["spec"]["template"]["spec"]
    fallback.setdefault("nodeSelector", {}).update(
        {"karpenter.sh/nodepool": stable_pool, "karpenter.sh/capacity-type": "on-demand"}
    )
    # A pool-specific toleration, when present, must follow the new selector.
    for toleration in fallback.get("tolerations", []):
        if (
            toleration.get("key") == "karpenter.sh/nodepool"
            and toleration.get("operator", "Equal") == "Equal"
        ):
            toleration["value"] = stable_pool
    env = fallback["containers"][0].setdefault("env", [])
    env[:] = [v for v in env if v["name"] != "CHECKPOINT_STABLE_CAPACITY"]
    env.append({"name": "CHECKPOINT_STABLE_CAPACITY", "value": "1"})
    for job in (primary, stable):
        checksum = hashlib.sha256(json.dumps(job, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        job["metadata"].setdefault("annotations", {})[FINGERPRINT] = checksum
    return primary, stable


def interrupted(status):
    terminated = [
        container["state"]["terminated"]
        for container in status.get("containerStatuses", [])
        if "terminated" in container.get("state", {})
    ]
    if any(entry.get("reason") == "OOMKilled" for entry in terminated):
        return False
    return (
        status.get("reason") == "Evicted"
        or any(
            c["type"] == "DisruptionTarget" and c["status"] == "True" for c in status.get("conditions", [])
        )
        or any(entry.get("exitCode") in (75, 78, 137, 143) for entry in terminated)
    )


def supervise(template, stable_pool, kubectl, timeout=3600, poll_seconds=2):
    """Safe to restart: deterministic names and a template fingerprint identify both attempts."""
    deadline = time.monotonic() + timeout
    for index, job in enumerate(jobs(template, stable_pool)):
        name = job["metadata"]["name"]
        result = kubectl(["create", "-f", "-"], job)
        if result.returncode and "AlreadyExists" not in result.stderr:
            raise RuntimeError(result.stderr)
        while True:
            current = kubectl(["get", "job", name, "-o", "json"], None)
            current.check_returncode()
            info = json.loads(current.stdout)
            if (
                info["metadata"].get("annotations", {}).get(FINGERPRINT)
                != job["metadata"]["annotations"][FINGERPRINT]
            ):
                raise ValueError(f"job {name} belongs to another submission")
            conditions = info.get("status", {}).get("conditions", [])
            terminal = next(
                (
                    c["type"]
                    for c in conditions
                    if c["type"] in ("Complete", "Failed") and c["status"] == "True"
                ),
                None,
            )
            if terminal == "Complete":
                return name
            if terminal == "Failed":
                pods = kubectl(
                    [
                        "get",
                        "pods",
                        "-l",
                        "batch.kubernetes.io/controller-uid=" + info["metadata"]["uid"],
                        "-o",
                        "json",
                    ],
                    None,
                )
                pods.check_returncode()
                failures = [
                    p["status"]
                    for p in json.loads(pods.stdout)["items"]
                    if p["status"].get("phase") == "Failed"
                ]

                if index or not failures or not all(interrupted(s) for s in failures):
                    raise RuntimeError(f"job {name} failed: {conditions}")
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"job {name} still active; rerun the supervisor to continue observing it")
            time.sleep(poll_seconds)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "template", type=Path, help="JSON Job manifest with the prepared PVC and worker arguments"
    )
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--stable-pool", required=True)
    parser.add_argument("--timeout", type=int, default=3600)
    args = parser.parse_args()
    template = json.loads(args.template.read_text())
    if template["metadata"].get("namespace", args.namespace) != args.namespace:
        parser.error("manifest and target namespaces differ")

    def invoke(command, body):
        return subprocess.run(
            ["kubectl", "--context", args.context, "-n", args.namespace, *command],
            input=json.dumps(body) if body else None,
            text=True,
            capture_output=True,
            timeout=30,
        )

    print(supervise(template, args.stable_pool, invoke, args.timeout))
