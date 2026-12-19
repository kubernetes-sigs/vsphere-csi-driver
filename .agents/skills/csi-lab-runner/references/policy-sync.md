## Worked example — Supervisor policy synchronization

The original CRD run exercised manually installed schemas before controller support. The later controller run used existing CRDs, discovered missing RBAC and demonstrated a stale resizer capability probe. These are historical clues. Establish current behavior independently.

### Verify prerequisites

Follow `--manual feature-gates` for required transitions. For a Guest test also check both paired pvCSI switches and Supervisor mappings. Use `--manual spbm-api` and `--manual namespace` to obtain compatible policies, quota and VACs. If watches fail, use `--manual lab-admin` to compare current permissions with the target manifest. Do not repair an intentionally missing prerequisite before observing the expected failure.

Check the Supervisor context, live schema and versions of the syncer, driver and external resizer. Confirm effective `supports_CNS_batch_relocate_policy_sync` and `supports_VM_PVC_storage_policy_mutability` by name. Check VolumeAttributesClass (VAC) API discovery and the two established CRDs. Separate test-user permissions from controller watch and update permissions.

```sh
kubectl --kubeconfig "$CFG" --context "$CTX" get capabilities supervisor-capabilities -o json |
  jq '.status.supervisor | {supports_CNS_batch_relocate_policy_sync,supports_VM_PVC_storage_policy_mutability}'
kubectl --kubeconfig "$CFG" --context "$CTX" api-resources --api-group=storage.k8s.io
kubectl --kubeconfig "$CFG" --context "$CTX" explain cnsvolumepolicysync.spec
kubectl --kubeconfig "$CFG" --context "$CTX" auth can-i create cnsvolumepolicysyncs.cns.vmware.com
```

For a clean-install test, check initial absence and watch the build establish its own CRDs. Preinstallation would mask a failure. For upgrade tests, record the starting schema. If testing late enablement, vary each gate independently with authorization and verify process exit, new build logs, workers, watch health and resizer capability discovery.

### Exercise a scoped sweep

1. Use two detached test PVCs and an assigned policy with corresponding VACs. Record private mappings to Supervisor PV handles, CNS policies, storage classes, requested and current VACs. Confirm the baseline. Keep one claim as a control.
2. When explicitly testing drift, use `ReconfigVolumePolicy` from `--manual cns-api` on the selected backing volume. Check the task and per-volume result, then query CNS again. Verify that its policy changed while the PVC still names the original class. Keep the original policy ID for recovery.
3. Persist a fresh cluster-scoped planning object with exactly one selector. Use the Supervisor PV handle, including for a PVC-backed Guest path. Replace the example value with the test volume. Kubernetes server dry-run alone checks admission, without exercising the controller.

```yaml
apiVersion: cns.vmware.com/v1alpha1
kind: CnsVolumePolicySync
metadata:
  generateName: csi-lab-plan-
spec:
  dryRun: true
  volumeIDs:
    - "<supervisor-test-volume-id>"
```

4. Match namespaced `cnsvpsitem` objects by `spec.syncUID` to the `cnsvps` UID. Check the planned target, counters, conditions and unchanged PVC fields and annotations on both claims. A dry run can finish with `Planned` items. If testing validation, check conflicting or empty selectors, negative concurrency and spec mutation against the live schema.
5. Only when a real change is requested, create a **new** sweep with the same verified scope and `dryRun: false`. The spec is immutable and dry run defaults to false. Avoid `allVolumes` unless the broad scope is explicitly authorized. Follow PVC modification events, item states, summary counters and CNS policy. Verify requested and current VAC match the target, modification status clears, StorageClass is unchanged and the control is untouched.
6. Investigate unexpected skipped, failed, unmatched or unresolved volumes even on `Completed`. Verify Guest support in the tested build, including `allowVKSPath`. The historical Supervisor success established no Guest coverage. Capture evidence before TTL expiry. Delete only run-owned sweeps, verify owned items disappear and check for outstanding modifications before PVC cleanup.
