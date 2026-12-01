"""Supervisor decisions for interrupted, permanently failed and unrelated Kubernetes Jobs."""

import json
import subprocess
import unittest

from kubernetes_job import jobs, supervise


class Supervisor(unittest.TestCase):
    def setUp(self):
        self.manifest = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": "rollup"},
            "spec": {
                "template": {
                    "spec": {
                        "restartPolicy": "Never",
                        "terminationGracePeriodSeconds": 60,
                        "containers": [{"name": "worker", "args": ["run-ducklake"]}],
                        "volumes": [{"name": "jobs", "persistentVolumeClaim": {"claimName": "jobs"}}],
                    }
                }
            },
        }
        self.created = {}

    def kube(self, pod, *, collision=False):
        def invoke(command, resource):
            response = {}
            if resource:
                self.created[resource["metadata"]["name"]] = resource
            elif command[:2] == ["get", "job"]:
                name = command[2]
                metadata = dict(self.created[name]["metadata"], uid="fixture")
                if collision:
                    metadata["annotations"] = {}
                response = {
                    "metadata": metadata,
                    "status": {"conditions": [{"type": "Failed", "status": "True"}]},
                }
            else:
                response = {"items": [{"status": {"phase": "Failed", **pod}}]}
            return subprocess.CompletedProcess(command, 0, json.dumps(response), "")

        return invoke

    def test_budget_respects_pod_grace_and_stable_job_reuses_pvc(self):
        primary, stable = jobs(self.manifest, "on-demand-pool")
        spec = stable["spec"]["template"]["spec"]
        self.assertEqual(spec["containers"][0]["args"][-2:], ["--pause-budget", "55"])
        self.assertEqual(spec["nodeSelector"]["karpenter.sh/capacity-type"], "on-demand")
        self.assertEqual(spec["volumes"], primary["spec"]["template"]["spec"]["volumes"])

    def test_oom_with_disruption_condition_is_reported(self):
        pod = {
            "conditions": [{"type": "DisruptionTarget", "status": "True"}],
            "containerStatuses": [{"state": {"terminated": {"exitCode": 137, "reason": "OOMKilled"}}}],
        }
        with self.assertRaisesRegex(RuntimeError, "job rollup failed"):
            supervise(self.manifest, "on-demand-pool", self.kube(pod))
        self.assertEqual(list(self.created), ["rollup"])

    def test_fallback_itself_failing_is_terminal(self):
        with self.assertRaisesRegex(RuntimeError, "rollup-stable failed"):
            supervise(self.manifest, "on-demand-pool", self.kube({"reason": "Evicted"}))
        self.assertEqual(list(self.created), ["rollup", "rollup-stable"])

    def test_different_template_cannot_adopt_a_job(self):
        with self.assertRaisesRegex(ValueError, "another submission"):
            supervise(self.manifest, "on-demand-pool", self.kube({}, collision=True))
        self.assertEqual(list(self.created), ["rollup"])
