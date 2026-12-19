## Access an existing testbed

### Identify the lab

For a paired Supervisor and VKS lab, match the supplied VC to the authorized job's `testbedInfo.json` or lab inventory. The historical deployment jobs were `csi-wcp-gc-rwx` and `csi-wcp-gc-rwx-new`. The job owner and E2E settings distinguish a manual reservation from an active automation run. Check the Nimbus lease when available. Avoid changes during another run or after lease expiry. Provisioning and lease extension are separate requests.

Use only the relevant endpoint and cluster metadata. Never reproduce whole job artifacts, access files or historical credentials. Treat a new IP, a recycled reservation or a changed host key as a new target.

### VC appliance root login

For a supplied VC IP, use the user's chosen root password reference. The private file must be outside the checkout, owner-only (e.g. mode 600), with one line. Alternatively name an existing environment variable. Do not request a literal password, print it, put it in shell history or copy it to a report. Keep tracing off. Run helpers from the skill directory.

```sh
python3 scripts/vc_preflight.py --vc "$VC" --root-password-file "$ROOT_PASSWORD_PATH"
```

For an environment variable, use `--root_password VC_ROOT_PASSWORD` or its alias `--root-password-env VC_ROOT_PASSWORD` in place of the file option. Pass the variable name without a dollar sign.

The helper needs Python 3.9+, OpenSSH with forced askpass and a trusted appliance host key. It checks one SSH login with the read-only `help` command. Verify an unknown key through the lab owner or inventory. Stop on denial or identity mismatch. If the appliance shell cannot run the check, use the lab's authorized login method and establish what actually works. The helper closes the connection.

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
