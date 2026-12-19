## Enable and verify test features

Start from the operation under test. Trace its checks in the target checkout and match the deployed build, Kubernetes version and cluster flavor. A feature may have several independent switches. Record the desired and effective values at each required layer, who manages them, startup times and the original values for rollback. Leave intentional negative cases intact. Confirm authorization for shared changes and any downtime before writing.

### Determine which gates apply

| Layer | How to find the actual control |
| --- | --- |
| VC FSS | Check the release's feature owner instructions and the appliance's installed `feature-state-util -h`. Confirm the exact flag and which process reads it. |
| WCP | Look up `WCPFeatureStates` in `pkg/csi/service/common/constants.go` and read the live `supervisor-capabilities` object. Check the named capability's activation rule and dependencies. |
| Supervisor CSI | Trace `IsFSSEnabled` in `k8sorchestrator.go`. WCP-defined keys use effective capability status. For other features, inspect the configured Supervisor ConfigMap, commonly `csi-feature-states`. |
| Guest pvCSI | Locate the actual internal ConfigMap from the deployed controller arguments and matching manifest. Check `WCPFeatureStateAssociatedWithPVCSI`, Guest-only exceptions and Supervisor dependencies. Do not edit a replicated copy to change the source. |

For example, the Guest 1.35 manifest sets both of these internal keys to `"false"` by default. Inspect live values independently.

| Guest key | Paired Supervisor capability |
| --- | --- |
| `VM_PVC_STORAGE_POLICY_MUTABILITY` | `supports_VM_PVC_storage_policy_mutability` |
| `CNS_BATCH_RELOCATE_POLICY_SYNC` | `supports_CNS_batch_relocate_policy_sync` |

An ordinary Guest PVC policy change uses the mutability pair. The Guest policy sync workflow additionally uses the batch relocate pair. For policy mutability, some builds also use VC FSS `VM_PVC_STORAGE_POLICY_MUTABILITY`. Verify it for the target release. A Guest key does not establish a matching VC flag. Never derive a flag name by trimming `supports_`.

### VC feature state switch

Use the verified appliance shell from `--manual access`. Confirm the installed utility and supported options. Use the following form only on a build whose help confirms these meanings. Set `FLAG` to the single verified identifier.

```sh
command -v feature-state-util
feature-state-util -h
feature-state-util -s "$FLAG"
```

1. Confirm the read succeeded and distinguishes disabled, enabled and unknown. Preserve override versus inherited state where supported. If the flag is unknown, check the release, feature owner and inventory. Do not write guessed keys or change flags on ESXi instead.
2. For an authorized transition run **one** of `feature-state-util -e "$FLAG"` (enable) or `feature-state-util -d "$FLAG"` (disable). Requery with `-s` even after a disconnected shell. A timeout leaves the write outcome unknown.
3. Check the owning service's effective state and the downstream capability or API. Use `--manual lab-admin` only for a reload or restart required by that feature and release. Some switches apply during deployment or upgrade. If the phase has passed, report that prerequisite and keep testing unaffected paths.
4. Restore the original value or remove a run-added override through the documented reset operation. Check the active value and dependent services again. If a reversible procedure is unavailable, establish the recovery plan before changing a shared lab.

### Supervisor capability

Run from the skill directory. Use the verified Supervisor `CFG` and `CTX`. Use a private `RUN_DIR`, a unique patch filename per operation and the exact `KEY`. Inspect only the selected entry and its effective status. A missing field or multiple matches require checking the live schema and release before editing.

```sh
caps=capabilities.iaas.vmware.com
obj=supervisor-capabilities
kubectl --kubeconfig "$CFG" --context "$CTX" get "$caps" "$obj" -o json |
  jq -e --arg key "$KEY" '{uid:.metadata.uid,
    entry:[.spec.supervisor[] | select(.name==$key)],
    effective:.status.supervisor[$key].activated} | select(.entry|length==1)'
kubectl --kubeconfig "$CFG" --context "$CTX" auth can-i patch "$caps/$obj"
```

Inspect `activatedWhenRule` or `activationRule`, `spec.infra`, `spec.services` and Kubernetes version where applicable. Set `OBJ_UID` and `BEFORE` from the baseline, and `AFTER` to the requested boolean. Skip an already matching spec. If activation differs, resolve the dependencies. Never patch status or remove an activation rule.

```sh
set -eu
kubectl --kubeconfig "$CFG" --context "$CTX" get "$caps" "$obj" -o json |
  python3 scripts/gate_patch.py --uid "$OBJ_UID" --key "$KEY" \
    --before "$BEFORE" --after "$AFTER" > "$RUN_DIR/wcp.patch"
kubectl --kubeconfig "$CFG" --context "$CTX" patch "$caps" "$obj" \
  --type=json --patch-file "$RUN_DIR/wcp.patch" --dry-run=server -o name
```

After confirming the preview and authorization, repeat the **patch command** without `--dry-run=server`. The helper tests UID, resource version, entry name and old boolean. On conflict reread the object and recompute the patch only if the same transition is still needed and authorized. Never reuse a log's array index. Poll the inspection query with a deadline until the same UID has the intended enabled and effective values. A missing status is unknown.

### Supervisor or Guest CSI ConfigMap

Verify `CFG`, `CTX`, `CSI_NS` and the live `CM` for this specific component. Guest defaults include `internal-feature-states.csi.vsphere.vmware.com`. Inspect owner references and field managers first. If managed, follow `--manual lab-admin` to change the authoritative setting. For an authorized direct edit of an existing string flag, use fresh values for this ConfigMap.

```sh
set -eu
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" get cm "$CM" -o json |
  jq -e --arg key "$KEY" '{uid:.metadata.uid,value:.data[$key]} | select(.value!=null)'
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" get cm "$CM" -o json |
  python3 scripts/gate_patch.py --uid "$OBJ_UID" --configmap "$CM" --namespace "$CSI_NS" \
    --key "$KEY" --before "$BEFORE" --after "$AFTER" > "$RUN_DIR/csi.patch"
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" patch cm "$CM" \
  --type=json --patch-file "$RUN_DIR/csi.patch" --dry-run=server -o name
```

Repeat the approved patch command without dry-run, then read back the exact key. The helper rejects absent keys, immutable ConfigMaps and ambiguous states. For an absent key, check version support, defaults, package values and manifest ownership before considering a separate addition. Editing one ConfigMap cannot turn on a different layer.

### Verify behavior and restore

- Check the target process and test the actual API. For policy sync, compare pre-change logs with the late-enablement watcher, syncer exit, new startup and workers. Check v1 VAC discovery and the resizer's `MODIFY_VOLUME` probe separately. A syncer restart alone leaves other containers running.
- For Guest, check both resizers and the Guest syncer's cached Supervisor state. In `pkg/syncer/metadatasyncer.go` these Guest watchers start only when the internal key is already enabled and the paired capability is off. An internal flag changed after startup may need an authorized refresh. Recheck the actual feature path after any refresh.
- If values revert, find the reconciler. If effective values change but behavior stays stale, check feature caching, service health and build identity before a scoped rollout. If testing late enablement itself, record a failed automatic transition before any manual recovery.
- Restore only run changes in reverse dependency order. For each patch use a fresh object, original UID and key, with `BEFORE` and `AFTER` swapped. Never overwrite another writer's change. Verify the original effective states and controller health. A process that cached an enabled feature may need a separate approved reload after disablement.
