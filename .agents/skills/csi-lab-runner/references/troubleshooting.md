## Troubleshooting

Preserve the original symptom, time window, test step and expected invariant. Read fresh state before repeating a write, especially after a timeout or lost response. Compare the installed version, available commands and API schema with the procedure. Change one relevant variable and rerun the failing check. Retry transient failures within a finite deadline. Stop repeating a step that yields no new evidence.

### Recover and continue

1. Record the last verified step, intended effect, object UID or task reference, observed state and pending cleanup privately. Determine whether this was a setup failure, the failure under test or an expected rejection. Keep the original result visible.
2. Locate the failing layer using the table. Read the exact deployed schema, command help, pinned SDK and matching controller or E2E code. When needed, consult the release's product documentation or authorized internal runbooks. Use sanitized search terms. Treat examples as evidence and verify applicability against the target.
3. On a lost reply, inspect the original task and read back all affected objects. If the operation completed, adopt the verified outcome. If still pending, watch it. For mixed results retry only the confirmed missing work after fixing the cause. If ownership or outcome is uncertain, pause that write and continue independent cases.
4. Try another supported route that tests the same behavior, such as a typed SDK call when a CLI lacks the option. Validate the smallest change by dry-run, simulator or readback. Use `--manual lab-admin` for authorized RBAC repairs. Never bypass access controls, disable validation or substitute a different storage path to get a passing result.
5. Once the prerequisite is verified, resume the original assertion and continue through cleanup and reporting. If evidence shows a product defect, preserve the failing verdict even after a workaround. If blocked, identify the precise missing input, attempted alternatives and remaining independent results.

| Symptom | Discriminating checks and recovery |
| --- | --- |
| Wrong target or denied login | Match the reservation, API endpoint and context. Verify host identity and authorized login method. Stop the affected connection on denial. Continue offline analysis. |
| Gate changed but feature inactive | Use `--manual feature-gates` to compare VC state, activation rules, effective WCP status, CSI flags and process startup. Check ownership and cached probes with `--manual lab-admin`. |
| Missing policy or no placement | Use `--manual spbm-api` to check profile visibility, capability metadata, tag association, hub results and zone coverage. Resolve the exact policy ID before changing an assignment. |
| Class absent or claim rejected | Use `--manual namespace` to check assignment, quota, storage policy usage, VAC API and Supervisor mappings. Compare the owner and effective permissions before manually creating anything. |
| Missing API or failed watch | Check API discovery, CRD establishment, effective gates, service account and role bindings. Compare the matching versioned manifest. A syncer update can leave an older role unable to list resources. Capture the gap before any authorized fix. |
| CNS timeout or mixed results | Use `--manual cns-api` to identify the result type. Recover the original task when possible and query each affected object. Check per-item faults even for a successful task. Reconcile ambiguous results before retrying any write. |
| Controller unavailable | Inspect pod events, placement, services, endpoints and relevant ConfigMap settings. Check leaders and which replica handled the operation. Save current and previous container logs before restarting. |
| Image pull failure | Separate missing tag, wrong platform, denied pull and trust errors. Check the node's registry access and image pull policy. Restore the original workload if rollout stalls. |
| Local image missing | Match runtime, `k8s.io` namespace, actual image reference, platform and scheduled node. A historical archive with a missing index imported with `ctr -n k8s.io images import --all-platforms`. Verify archive contents before using this workaround. |
| Pending after placement change | Compare hostname labels, control-plane selectors, taints, anti-affinity, replica count and rollout strategy. Restore the original constraints before scaling up. |
| Claim pending or mount failed | Inspect quota, policy, topology, binding mode, PVC events, PV and VolumeAttachment. Check VM/CNS attachments. For Guest also inspect Supervisor events. Check the affected node plugin and registrar, or Spherelet for Supervisor. |
| Policy item stuck `InProgress` | Compare resizer startup time with gate activation. Look for `Modify not supported` and check driver `MODIFY_VOLUME`. A syncer restart leaves the resizer running. A full controller rollout refreshed a stale probe in one lab. Confirm authorization for any new rollout and verify actual PVC convergence. |
| PVC modification stalls after capability discovery | Check both Guest and Supervisor resizers where applicable. Follow the Supervisor PVC annotations `cns.vmware.com/migration-cr-kind` and `cns.vmware.com/migration-cr-name` to the Mobility Operator resource. Inspect discovery and watch permissions. Match `CNSVolumeInfo.status.migrationTargetStoragePolicyID` to the intended SPBM ID before trusting `migrationConditions`. A terminal condition for an earlier target cannot prove success. |
| Unresolved after timeout | Record the terminal test outcome and check for later convergence separately. Avoid starting another conflicting operation while work remains in flight. |

For CSI calls inspect `vsphere-csi-controller`. Pair it with `csi-provisioner`, `csi-attacher`, `csi-resizer` or `csi-snapshotter` as appropriate. For CNS operator reconciliation inspect `vsphere-syncer`. Filter logs to the relevant pod, container, run time and object privately. Include previous logs after a restart. Keep only sanitized observations.

If the documented route is unavailable, use an equivalent authorized API, client or procedure that preserves the test's assertion. A workaround that bypasses the behavior under test leaves the original case failed or blocked. Report the recovery as a separate observation.

### Carry findings into the post-run review

When a documented step fails or an unfamiliar operation succeeds, retain the relevant instruction or gap, affected flavor and versions, observed symptom, verified procedure and confirming readback for `--manual reporting`. Include prerequisites, cleanup and any remaining uncertainty. A failed run can still establish a useful diagnostic check. A retry that happened to succeed cannot establish the cause. Preserve those distinctions while continuing the test.
