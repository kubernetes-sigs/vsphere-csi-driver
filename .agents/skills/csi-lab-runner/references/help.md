# CSI Lab Runner

- `$csi-lab-runner --manual [topic]` displays the full offline manual or one chapter.
- `$csi-lab-runner --help` shows this reference.
- `$csi-lab-runner --vc <IP> --root_password <name> <request>` reads the VC root password from a named environment variable. `--root-password-env <name>` is an alias.
- `$csi-lab-runner --vc <IP> --root-password-file <path> <request>` uses a private VC root password file.

Available topics: access, operations, feature-gates, spbm-api, namespace, lab-admin, cns-api, testing, deployment, artifactory, policy-sync, troubleshooting, reporting

Use one root password reference for a new VC appliance login. CNS, SPBM and namespace APIs need authorized vSphere API access.
Keep passwords out of chat.
Manual and help requests never connect. Manual takes precedence.

After a run, the runner offers numbered skill updates when it verifies new or corrected guidance.
Approve all guidance, select items or skip. Changes to persistent code or tests need separate approval.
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
```
