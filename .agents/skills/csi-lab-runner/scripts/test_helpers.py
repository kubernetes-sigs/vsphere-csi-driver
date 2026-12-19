"""Run with python3 -B scripts/test_helpers.py. No lab access or external packages."""

from argparse import Namespace
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import controller_patch
import evidence
import gate_patch
import manual
import vc_preflight


SCRIPTS = Path(__file__).resolve().parent


def run(script, *args, stdin=""):
    return subprocess.run([sys.executable, "-B", str(SCRIPTS / script), *args],
                          text=True, input=stdin, capture_output=True, env={"PATH": ""})


class DisplayTests(unittest.TestCase):
    def test_setup_topics_are_available_offline(self):
        help_text = run("manual.py", "--help").stdout
        for topic in ("feature-gates", "namespace", "spbm-api", "lab-admin", "cns-api"):
            with self.subTest(topic=topic):
                self.assertIn("--manual " + topic, help_text)
                expected = (SCRIPTS.parent / "references" / (topic + ".md")).read_text()
                result = run("manual.py", "--vc", "192.0.2.5", "--help", "--manual", topic,
                             "--root-password-file", "/missing", "enable", "now")
                self.assertEqual(result.returncode, 0)
                self.assertEqual(result.stdout, expected)

    def test_complete_manual_and_every_topic(self):
        chapters = []
        for topic, name in manual.CHAPTERS.items():
            expected = (SCRIPTS.parent / "references" / name).read_text(encoding="utf-8").strip()
            result = run("manual.py", "--manual", topic)
            self.assertEqual(result.stdout.strip(), expected)
            chapters.append(expected)
        result = run("manual.py", "--manual")
        self.assertTrue(result.stdout.strip().endswith("\n\n".join(chapters)))

    def test_display_precedence_without_lab_tools(self):
        result = run("manual.py", "--vc", "192.0.2.5", "--root_password", "VC_ROOT_PASSWORD",
                     "--help", "--manual", "artifactory", "deploy", "now")
        self.assertEqual(result.stdout, run("manual.py", "--manual", "artifactory").stdout)
        self.assertEqual(run("manual.py", "--help").stdout.strip(), manual.HELP)
        unknown = run("manual.py", "--manual", "../../SKILL.md")
        self.assertIn(manual.TOPICS, unknown.stdout)
        self.assertNotIn("SKILL.md", unknown.stdout)


class GateTests(unittest.TestCase):
    def setUp(self):
        self.key = "supports_example"
        self.flags = [{"name": "other", "enabled": False},
                      {"name": self.key, "enabled": False}]
        self.caps = {"apiVersion": "iaas.vmware.com/v1alpha1", "kind": "Capabilities",
                     "metadata": {"uid": "uid", "resourceVersion": "7",
                                  "name": "supervisor-capabilities"},
                     "spec": {"supervisor": self.flags}}
        self.cm = {"apiVersion": "v1", "kind": "ConfigMap",
                   "metadata": {"uid": "cm-uid", "resourceVersion": "9",
                                "name": "csi-feature-states", "namespace": "csi"},
                   "data": {"FLAG": "false", "other": "true"}}

    def test_capability_moves_between_enable_and_rollback(self):
        ops = gate_patch.build(self.caps, uid="uid", key=self.key, before="false", after="true")
        self.assertEqual([op["value"] for op in ops[:-1]], ["uid", "7", self.key, False])
        self.assertTrue(all(op["op"] == "test" for op in ops[:-1]))
        self.assertEqual(ops[-1], {"op": "replace", "path": "/spec/supervisor/1/enabled",
                                   "value": True})
        self.flags[1]["enabled"] = True
        self.flags.reverse()
        self.caps["metadata"]["resourceVersion"] = "8"
        undo = gate_patch.build(self.caps, uid="uid", key=self.key, before="true", after="false")
        self.assertEqual(undo[1]["value"], "8")
        self.assertEqual(undo[-1]["path"], "/spec/supervisor/0/enabled")
        self.assertIs(undo[-1]["value"], False)

    def test_refuse_uncertain_identity_or_state(self):
        args = ["--uid", "uid", "--key", self.key, "--before", "false", "--after", "true"]
        for entries in ([], [self.flags[1]] * 2, [{"name": self.key, "enabled": True}],
                        [{"name": self.key, "enabled": "false"}], [{"name": self.key}]):
            self.caps["spec"]["supervisor"] = entries
            result = run("gate_patch.py", *args, stdin=json.dumps(self.caps))
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
        self.caps["spec"]["supervisor"] = self.flags
        self.caps["metadata"]["uid"] = "replacement"
        self.assertNotEqual(run("gate_patch.py", *args, stdin=json.dumps(self.caps)).returncode, 0)

    def test_flag_is_a_string_in_an_exact_configmap(self):
        args = ["--uid", "cm-uid", "--key", "FLAG", "--before", "false", "--after", "true",
                "--namespace", "csi", "--configmap", "csi-feature-states"]
        result = run("gate_patch.py", *args, stdin=json.dumps(self.cm))
        ops = json.loads(result.stdout)
        self.assertEqual(ops[-1], {"op": "replace", "path": "/data/FLAG", "value": "true"})
        self.assertEqual(ops[-2], {"op": "test", "path": "/data/FLAG", "value": "false"})
        for field, value in (("namespace", "wrong"), ("name", "other"), ("deletionTimestamp", "now")):
            obj = dict(self.cm, metadata={**self.cm["metadata"], field: value})
            self.assertNotEqual(run("gate_patch.py", *args, stdin=json.dumps(obj)).returncode, 0)
        for obj in (dict(self.cm, immutable=True), dict(self.cm, data={}),
                    dict(self.cm, data={"FLAG": False})):
            self.assertNotEqual(run("gate_patch.py", *args, stdin=json.dumps(obj)).returncode, 0)


class LoginTests(unittest.TestCase):
    def test_root_password_cli(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "root-input"
            path.write_text("synthetic\n")
            path.chmod(0o600)
            for option, ref in (("--root_password", "TEST_ONLY"),
                                ("--root-password-env", "TEST_ONLY"),
                                ("--root-password-file", str(path))):
                argv = ["vc_preflight.py", "--vc", "192.0.2.5", option, ref]
                with self.subTest(option=option), patch.object(sys, "argv", argv), \
                        patch.dict(os.environ, {"TEST_ONLY": "synthetic"}, clear=True), \
                        patch.object(vc_preflight, "check", return_value="ok") as check, \
                        patch("builtins.print") as output:
                    vc_preflight.main()
                    check.assert_called_once_with("192.0.2.5", "synthetic")
                    output.assert_called_once_with("ok")

    def test_root_password_requires_one_reference(self):
        for refs in ([], ["--root_password", "MISSING", "--root-password-file", "/missing"],
                     ["--root_password", "invalid reference"]):
            result = run("vc_preflight.py", "--vc", "192.0.2.5", *refs)
            self.assertEqual(result.returncode, 2)
            self.assertNotIn("invalid reference", result.stderr)

    def test_private_file_and_reference(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "input"
            args = Namespace(root_password_file=str(path), root_password_env=None)
            path.write_bytes(b" spaces $()!\r\n")
            path.chmod(0o600)
            self.assertEqual(vc_preflight.read_root_password(args), " spaces $()!")
            path.chmod(0o644)
            with self.assertRaises(ValueError):
                vc_preflight.read_root_password(args)
            path.chmod(0o600)
            path.write_bytes(b"one\ntwo")
            with self.assertRaises(ValueError):
                vc_preflight.read_root_password(args)
        args = Namespace(root_password_env="TEST_ONLY")
        with patch.dict(os.environ, {"TEST_ONLY": "dummy"}, clear=True):
            self.assertEqual(vc_preflight.read_root_password(args), "dummy")
        with patch.dict(os.environ, {}, clear=True), self.assertRaises(ValueError):
            vc_preflight.read_root_password(args)

    def test_login_is_fixed_and_denied_once(self):
        dummy = "synthetic ! $()"
        invoke = subprocess.run
        paths = []

        def fake_ssh(argv, **kwargs):
            self.assertEqual(argv[-2:], ["root@192.0.2.5", "help"])
            self.assertIn("StrictHostKeyChecking=yes", argv)
            self.assertIn("NumberOfPasswordPrompts=1", argv)
            self.assertNotIn(dummy, " ".join(argv))
            env = kwargs["env"]
            shim = Path(env["SSH_ASKPASS"])
            paths.append(shim)
            self.assertNotIn(dummy, shim.read_text())
            output = invoke([str(shim)], env=env, capture_output=True, check=True)
            self.assertEqual(output.stdout, (dummy + "\n").encode())
            return subprocess.CompletedProcess(argv, 255, stderr=b"Permission denied " + dummy.encode())

        with patch.object(subprocess, "run", side_effect=fake_ssh) as ssh:
            with self.assertRaises(SystemExit) as err:
                vc_preflight.check("192.0.2.5", root_password=dummy)
            ssh.assert_called_once()
        self.assertNotIn(dummy, str(err.exception))
        self.assertFalse(paths[0].exists())


class PatchTests(unittest.TestCase):
    def setUp(self):
        self.pod = {"containers": [{"name": "syncer", "image": "old"}, {"name": "sidecar"}],
                    "nodeSelector": {"control-plane": ""}}
        self.deploy = {"apiVersion": "apps/v1", "kind": "Deployment",
                       "metadata": {"uid": "run", "resourceVersion": "8"},
                       "spec": {"replicas": 2, "template": {"spec": self.pod}}}
        self.opts = dict(uid="run", container="syncer", from_image="old", to_image="new")

    def test_registry_preserves_placement_and_other_containers(self):
        result = controller_patch.build(self.deploy, **self.opts)
        self.assertEqual(result["metadata"], self.deploy["metadata"])
        self.assertEqual(result["spec"]["template"]["spec"],
                         {"containers": [{"name": "syncer", "image": "new"}]})

    def test_local_requires_single_replica_and_matching_pin(self):
        with self.assertRaises(ValueError):
            controller_patch.build(self.deploy, pin="target", **self.opts)
        self.deploy["spec"]["replicas"] = 1
        result = controller_patch.build(self.deploy, pin="target", **self.opts)
        changes = result["spec"]["template"]["spec"]
        self.assertEqual(changes["nodeSelector"], {controller_patch.HOST: "target"})
        self.pod["nodeSelector"].update(changes["nodeSelector"])
        self.pod["containers"][0]["image"] = "new"
        self.opts.update(from_image="new", to_image="old")
        for flags in ({"pin": "other"}, {"unpin": "other"}):
            with self.assertRaises(ValueError):
                controller_patch.build(self.deploy, **flags, **self.opts)
        restore = controller_patch.build(self.deploy, unpin="target", **self.opts)
        self.assertEqual(restore["spec"]["template"]["spec"]["nodeSelector"],
                         {controller_patch.HOST: None})

    def test_conflicting_state_stops_patch(self):
        for field in ("uid", "container", "from_image"):
            with self.assertRaises(ValueError):
                controller_patch.build(self.deploy, **{**self.opts, field: "changed"})


class EvidenceTests(unittest.TestCase):
    def test_vac_convergence_can_be_the_old_policy(self):
        claim = {"kind": "PersistentVolumeClaim", "spec": {"volumeAttributesClassName": "old"},
                 "status": {"currentVolumeAttributesClassName": "old"}}
        for target, match in [("new", False), ("old", True)]:
            result = run("evidence.py", "--expected-vac", target, stdin=json.dumps(claim))
            self.assertNotIn(target, result.stdout + result.stderr)
            data = json.loads(result.stdout)
            self.assertTrue(data["vacConverged"])
            self.assertIs(data["vacMatchesTarget"], match)
        self.assertNotIn("vacMatchesTarget", evidence.measurements(claim))
        with self.assertRaises(ValueError):
            evidence.measurements({"kind": "Pod"}, "target")

    def test_pod_omits_private_data(self):
        digest = "sha256:" + "a" * 64
        item = {"name": "vsphere-syncer", "imageID": "private.invalid/image@" + digest,
                "message": "private", "ready": True}
        pod = {"kind": "Pod", "metadata": {"name": "private"}, "status": {"containerStatuses": [item]}}
        output = run("evidence.py", stdin=json.dumps(pod))
        self.assertEqual(json.loads(output.stdout)["containers"][0]["digest"], digest)
        self.assertNotIn("private", output.stdout + output.stderr)

    def test_claim_and_policy_summary(self):
        claim = {"kind": "PersistentVolumeClaim", "spec": {"volumeAttributesClassName": "a"},
                 "status": {"currentVolumeAttributesClassName": "b", "capacity": {"storage": "2Gi"}}}
        self.assertFalse(evidence.measurements(claim)["vacConverged"])
        claim["status"]["currentVolumeAttributesClassName"] = "a"
        self.assertTrue(evidence.measurements(claim)["vacConverged"])
        sweep = {"kind": "CnsVolumePolicySync",
                 "status": {"phase": "Completed", "summary": {"failed": 1, "planned": "private"}}}
        summary = evidence.measurements(sweep)
        self.assertEqual(summary["failed"], 1)
        self.assertIsNone(summary["planned"])

    def test_rejects_unknown_or_malformed_input(self):
        for value in ('{"kind":"Secret","data":"private"}', "private", "[]"):
            result = run("evidence.py", stdin=value)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("private", result.stderr)


if __name__ == "__main__":
    unittest.main()
