"""Offline packaging contracts; no cluster, registry or device access."""

import json
import unittest
from pathlib import Path

import kubernetes_validate
import yaml

HERE = Path(__file__).resolve().parent
TOOLS = {
    "tools/__init__.py",
    "tools/kiosk_preview.py",
    "tools/kiosk_renderer.py",
    "tools/kiosk_demo.html",
}
CLIENT = "src/brilliant_kiosk_client/*.py"


class PreviewPackage(unittest.TestCase):
    def test_local_schemas(self) -> None:
        for filename in ("isolation.yaml", "job.yaml"):
            for document in yaml.safe_load_all((HERE / filename).read_text()):
                kubernetes_validate.validate(document, "1.33.0", strict=True)

    def test_allowlisted_build_context_and_offline_entrypoint(self) -> None:
        recipe = (HERE / "Dockerfile").read_text().splitlines()
        ignore = (HERE / "Dockerfile.dockerignore").read_text().splitlines()
        self.assertEqual(ignore[0], "**")
        self.assertCountEqual(ignore[1:], [f"!{name}" for name in TOOLS | {CLIENT}])
        copies = [line.split()[1:] for line in recipe if line.startswith("COPY ")]
        self.assertEqual(len(copies), 2)
        self.assertCountEqual(copies[0][:-1], TOOLS)
        self.assertEqual(copies[0][-1], "tools/")
        self.assertEqual(copies[1], [CLIENT, "src/brilliant_kiosk_client/"])
        self.assertTrue(recipe[0].startswith("FROM python:3.13-"))
        for requirement in ("playwright==1.66.0", "Pillow==13.0.0", "--only-shell chromium"):
            self.assertIn(requirement, "\n".join(recipe))
        self.assertIn("WORKDIR /app", recipe)
        self.assertIn("ENV PYTHONPATH=src HOME=/tmp", recipe)
        self.assertEqual(recipe[-3], "USER 10001:10001")
        self.assertEqual(recipe[-2], "RUN --network=none python -m tools.kiosk_preview")
        self.assertEqual(
            json.loads(recipe[-1].removeprefix("ENTRYPOINT ")),
            ["python", "-m", "tools.kiosk_preview"],
        )
        self.assertFalse(any(line.startswith(("EXPOSE ", "CMD ", "ADD ")) for line in recipe))

    def test_dedicated_namespace_denies_all_network_traffic(self) -> None:
        namespace, policy = yaml.safe_load_all((HERE / "isolation.yaml").read_text())
        self.assertEqual(namespace["kind"], "Namespace")
        self.assertEqual(namespace["metadata"]["name"], "brilliant-kiosk-preview")
        self.assertEqual(
            namespace["metadata"]["labels"]["pod-security.kubernetes.io/enforce"], "restricted"
        )
        self.assertEqual(policy["kind"], "NetworkPolicy")
        self.assertEqual(policy["metadata"]["namespace"], namespace["metadata"]["name"])
        self.assertEqual(
            policy["spec"],
            {"podSelector": {}, "policyTypes": ["Ingress", "Egress"], "ingress": [], "egress": []},
        )

    def test_one_shot_no_credentials_or_host_access(self) -> None:
        job = yaml.safe_load((HERE / "job.yaml").read_text())
        self.assertEqual((job["apiVersion"], job["kind"]), ("batch/v1", "Job"))
        self.assertEqual(job["metadata"]["namespace"], "brilliant-kiosk-preview")
        spec = job["spec"]
        self.assertEqual(
            (spec["parallelism"], spec["completions"], spec["backoffLimit"]), (1, 1, 0)
        )
        self.assertLessEqual(spec["activeDeadlineSeconds"], 90)
        self.assertLessEqual(spec["ttlSecondsAfterFinished"], 600)
        pod = spec["template"]["spec"]
        self.assertEqual(
            set(pod),
            {
                "restartPolicy",
                "terminationGracePeriodSeconds",
                "automountServiceAccountToken",
                "enableServiceLinks",
                "dnsPolicy",
                "dnsConfig",
                "securityContext",
                "containers",
                "volumes",
            },
        )
        self.assertEqual(pod["restartPolicy"], "Never")
        self.assertIs(pod["automountServiceAccountToken"], False)
        self.assertIs(pod["enableServiceLinks"], False)
        self.assertEqual(pod["dnsPolicy"], "None")
        self.assertEqual(pod["dnsConfig"], {"nameservers": ["127.0.0.1"]})
        self.assertEqual(
            pod["securityContext"],
            {
                "runAsNonRoot": True,
                "runAsUser": 10001,
                "runAsGroup": 10001,
                "fsGroup": 10001,
                "seccompProfile": {"type": "RuntimeDefault"},
            },
        )
        (container,) = pod["containers"]
        self.assertEqual(
            set(container),
            {"name", "image", "imagePullPolicy", "securityContext", "resources", "volumeMounts"},
        )
        self.assertEqual(container["imagePullPolicy"], "Never")
        self.assertEqual(container["image"], "brilliant-kiosk-preview:offline")
        self.assertEqual(
            container["securityContext"],
            {
                "allowPrivilegeEscalation": False,
                "readOnlyRootFilesystem": True,
                "capabilities": {"drop": ["ALL"]},
            },
        )
        for group in ("requests", "limits"):
            self.assertEqual(
                set(container["resources"][group]), {"cpu", "memory", "ephemeral-storage"}
            )
        self.assertEqual(
            container["volumeMounts"],
            [{"name": "temp", "mountPath": "/tmp"}, {"name": "shm", "mountPath": "/dev/shm"}],
        )
        self.assertEqual(
            pod["volumes"],
            [
                {"name": "temp", "emptyDir": {"medium": "Memory", "sizeLimit": "256Mi"}},
                {"name": "shm", "emptyDir": {"medium": "Memory", "sizeLimit": "128Mi"}},
            ],
        )


if __name__ == "__main__":
    unittest.main()
