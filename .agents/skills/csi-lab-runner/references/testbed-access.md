## Access an existing testbed

### Identify the lab

For a paired Supervisor and VKS lab, match the supplied VC to the authorized job's `testbedInfo.json` or lab inventory. The historical deployment jobs were `csi-wcp-gc-rwx` and `csi-wcp-gc-rwx-new`. The job owner and E2E settings distinguish a manual reservation from an active automation run. Check the Nimbus lease when available. Avoid changes during another run or after lease expiry. Provisioning and lease extension are separate requests.

Use only the relevant endpoint and cluster metadata. Never reproduce whole job artifacts, access files or historical credentials. Treat a new IP, a recycled reservation or a changed host key as a new target.

### VC appliance root login

Use a literal IPv4 or IPv6 address matching the reservation and exactly one user-selected root password reference. Validate the inputs locally before connecting. Keep tracing off. Never ask for a literal password or expose it in chat, command arguments, history, files you generate, errors or reports.

- `--root_password VC_ROOT_PASSWORD` and `--root-password-env VC_ROOT_PASSWORD` name an existing environment variable. Accept a shell variable name only (letters, digits and underscores, no leading digit). Read it directly by name without a dollar sign or shell evaluation.
- `--root-password-file <path>` identifies a private file outside any checkout. Open without following symlinks or blocking on special files. Check the opened descriptor for a regular file owned by the current user with no group or other access. Read at most 4096 bytes plus one to detect overflow. Reject oversized files. Decode as UTF-8 and strip at most one final LF or CRLF.
- In either case require one nonempty value without CR, LF or NUL. Preserve spaces and punctuation. Reject missing or conflicting references without echoing inputs.

For a new login, use the lab's approved client. If scripting the check with OpenSSH, generate a temporary local check that performs **one** root login and runs only the read-only `help` command.

1. Verify the host key through trusted inventory or the owner. Require strict host key checking, disable automatic key updates and ignore custom SSH configuration. Use password authentication with one prompt, no TTY or stdin, a 10-second connect timeout and a 20-second overall deadline.
2. Use forced `SSH_ASKPASS` with a private, owner-executable prompt handler containing no secret. Supply the value only through the isolated child environment. Discard command output, capture errors privately for classification and remove the handler on every exit.
3. Report the outcome without raw output. Distinguish success, identity failure, denial, timeout, connectivity failure and unsupported shell. Stop on denial or identity mismatch. If login succeeded but the appliance shell lacks `help`, verify the supported read-only check with the lab's access instructions. Close the connection. Verify cluster and API access separately.

### Select vSphere API access

For CNS and SPBM, use the lab's authorized vSphere API identity and trusted vCenter SDK endpoint. The SSH check covers the appliance shell only. See `--manual cns-api` for the shared `withVC` login, `--manual spbm-api` for PBM and `--manual namespace` for separate REST access to assignments and tags. Use an approved API credential reference or authenticated client and keep secrets out of arguments and evidence. A direct backend test can run without Kubernetes access when the target and all required inputs are known.

### Select Kubernetes access

Appliance root, vSphere SSO, Kubernetes users and CSI service accounts have separate permissions. Start from the lab's approved access tool or its issued kubeconfigs. With an authorized SSO session and the vSphere kubectl plugin, use `kubectl vsphere login --help` for installed options. Select the Supervisor API server, then the intended Guest name and Supervisor namespace for VKS. Use an isolated kubeconfig for login. A VC IP alone does not select a Supervisor or identify a Guest.

If cluster access is missing, ask for the specific context or lab access procedure needed. Do not repurpose workload credentials. When multiple clusters match, resolve the target before any write. Prefer explicit `--kubeconfig` and `--context` on every operation over changing the user's current context.

```sh
kubectl --kubeconfig "$CFG" config get-contexts -o name
kubectl --kubeconfig "$CFG" --context "$CTX" version
kubectl --kubeconfig "$CFG" --context "$CTX" get deployment -A -l app=vsphere-csi-controller
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" get pods -o wide
kubectl --kubeconfig "$CFG" --context "$CTX" auth can-i create persistentvolumeclaims -n "$NS"
```

Compare the API endpoint and cluster identity with the reservation. If cross-namespace listing is restricted, query the assigned CSI namespace directly. Check the actual service account, controller, containers and node architecture. Confirm permissions per resource and verb, including cleanup. Record separate Supervisor and Guest bindings. In later examples `CFG`, `CTX`, `CSI_NS` and `NS` always refer to one verified cluster, its CSI namespace and the test namespace.
