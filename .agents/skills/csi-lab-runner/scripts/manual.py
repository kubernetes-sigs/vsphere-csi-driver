#!/usr/bin/env python3
"""Offline renderer for the same chapters the skill consults during tests."""

from pathlib import Path
import sys


CHAPTERS = {
    "access": "testbed-access.md",
    "operations": "testbed-operations.md",
    "feature-gates": "feature-gates.md",
    "spbm-api": "spbm-api.md",
    "namespace": "namespace.md",
    "lab-admin": "lab-admin.md",
    "cns-api": "cns-api.md",
    "testing": "test-design.md",
    "deployment": "image-deployment.md",
    "artifactory": "artifactory.md",
    "policy-sync": "policy-sync.md",
    "troubleshooting": "troubleshooting.md",
    "reporting": "reporting.md",
}
TOPICS = "Available topics: " + ", ".join(CHAPTERS)
HELP = f"""# CSI Lab Runner

- `$csi-lab-runner --manual [topic]` displays the full offline manual or one chapter.
- `$csi-lab-runner --help` shows this reference.
- `$csi-lab-runner --vc <IP> --root_password <name> <request>` reads the VC root password from a named environment variable. `--root-password-env <name>` is an alias.
- `$csi-lab-runner --vc <IP> --root-password-file <path> <request>` uses a private VC root password file.

{TOPICS}

Use one root password reference for a new VC appliance login. CNS, SPBM and namespace APIs need authorized vSphere API access.
Keep passwords out of chat.
Manual and help requests never connect. Manual takes precedence.

After a run, the runner offers numbered skill updates when it verifies new or corrected guidance.
Approve all guidance, select items or skip. Helper code and tests need separate approval.
See `$csi-lab-runner --manual reporting` for details.

```text
$csi-lab-runner --manual deployment
$csi-lab-runner --manual cns-api
$csi-lab-runner --manual feature-gates
$csi-lab-runner --manual spbm-api
$csi-lab-runner --manual namespace
$csi-lab-runner --manual lab-admin
$csi-lab-runner Test a Guest PVC policy change and verify the backing policy in CNS.
$csi-lab-runner Query CNS for snapshots of my test volume.
$csi-lab-runner --vc <IP> --root_password VC_ROOT_PASSWORD Test Guest PVC expansion.
$csi-lab-runner Summarize this run for a PR.
```"""


def main(args):
    if "--manual" not in args:
        print(HELP)
        return
    rest = args[args.index("--manual") + 1:]
    topic = rest[0].lower() if rest and not rest[0].startswith("--") else None
    if topic is not None and topic not in CHAPTERS:
        print("Unknown manual topic. " + TOPICS)
        return
    root = Path(__file__).resolve().parent.parent / "references"
    files = [CHAPTERS[topic]] if topic else CHAPTERS.values()
    if not topic:
        print("# CSI Dev Notes\n\n" + TOPICS + "\n")
    print("\n\n".join((root / name).read_text(encoding="utf-8").strip() for name in files))


if __name__ == "__main__":
    main(sys.argv[1:])
