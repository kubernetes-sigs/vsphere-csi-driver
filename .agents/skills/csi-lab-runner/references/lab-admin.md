## Diagnose and repair shared lab setup

Use the least disruptive change that restores the requested test conditions. Identify the reservation, affected workloads, owning controller, outage impact and recovery path first. Check existing authorization once for the relevant shared changes. Do not treat an access failure as permission to grant new rights.

### A controller cannot list, watch or update

1. Save the affected container's error, resource, API group, verb, subresource, namespace and time privately. Determine the actual service account from the running pod. Check the test user's permissions separately. A successful PVC create cannot demonstrate that a controller can list objects cluster-wide.
2. Check discovery and CRD establishment before RBAC. Compare the live role bindings, subjects and role references with the package for this Kubernetes version. For Supervisor use `manifests/supervisorcluster/<version>/cns-csi.yaml`. Inspect aggregated roles and package ownership. An image change leaves existing roles and bindings in place.
3. Use an authorized permission review. Run the service-account query below only if the caller may perform it. A denied review means permissions are still unknown. Request the appropriate authorized check if needed.

```sh
SA=$(kubectl --kubeconfig "$CFG" --context "$CTX" -n "$CSI_NS" get pod "$POD" \
  -o jsonpath='{.spec.serviceAccountName}')
kubectl --kubeconfig "$CFG" --context "$CTX" auth can-i create cnsvolumepolicysyncs.cns.vmware.com
if test -n "$SA"; then
  kubectl --kubeconfig "$CFG" --context "$CTX" auth can-i list cnsvolumepolicysyncitems.cns.vmware.com \
    --all-namespaces --as="system:serviceaccount:$CSI_NS:$SA"
fi
```

For policy sync also check sweep reads and updates including status and finalizers, item creation and watches, and discovery and watches for `storagepolicychanges.mobility-operator.vmware.com`. Respect cluster versus namespace scope. Check group-based grants when evaluating the service account.

### Apply a scoped RBAC correction

Prefer an authorized update of the owning package. For a permitted temporary correction on an unmanaged controller role, confirm the binding already targets the intended service account. Build `delta.json` as an array of only missing, approved rules using the matching manifest and the live permission checks. Split grouped resources when only one is needed. Review verbs, API groups, resource names and scope. Avoid wildcards, broad grants and changes to the tester's own privileges.

The example appends reviewed rules to an existing ClusterRole. Use a private directory. Set `ROLE_UID` from the confirmed baseline. Stop if the role is aggregated, deleting, has a different identity or no longer matches the reviewed rules.

```sh
set -eu
kubectl --kubeconfig "$CFG" --context "$CTX" get clusterrole "$ROLE" -o json |
  jq -e --arg uid "$ROLE_UID" --slurpfile d "$RUN_DIR/delta.json" '
    select(.metadata.uid==$uid and .metadata.deletionTimestamp==null and
           .aggregationRule==null and (.rules|type)=="array") |
    select(($d|length)==1 and ($d[0]|type)=="array" and ($d[0]|length)>0) |
    [{"op":"test","path":"/metadata/uid","value":$uid},
     {"op":"test","path":"/metadata/resourceVersion","value":.metadata.resourceVersion}]
    + [$d[0][] | {"op":"add","path":"/rules/-","value":.}]' > "$RUN_DIR/rbac.patch"
kubectl --kubeconfig "$CFG" --context "$CTX" patch clusterrole "$ROLE" \
  --type=json --patch-file "$RUN_DIR/rbac.patch" --dry-run=server -o json
```

Compare the preview with the saved baseline. For the authorized delta repeat the patch without dry-run and capture the new version. Recheck effective permissions, successful informer sync, new workers and an actual reconciliation. For rollback, locate each unique run-added rule by full value in a fresh read. Use JSON Patch tests for UID, resourceVersion and each exact rule, then remove its index in descending order. Stop on ambiguous ownership. Verify baseline access and report any dependency that still needs the change.

### A controller undoes the change or still uses the old setting

- Compare resource UID, generation, observed generation, events, `metadata.ownerReferences` and `managedFields[].manager` over time. Inspect the managing package or operator and its conditions. With package-managed pvCSI, discover the PackageInstall and its owning configuration before editing a generated ConfigMap. Prefer changing supported package values.
- For an authorized temporary pause on a dedicated lab, check `kubectl explain packageinstall.spec.paused` with the intended context and served API. Confirm the exact package namespace and owner. Preserve whether the field was absent or false. Guard the edit by UID and resourceVersion, dry-run it and verify the pause takes effect before changing a child. If unsupported or reconciled back, use the owning configuration. Never fight a reconciler with repeated patches.
- Restore temporary child changes before resuming the owner. Restore the exact pause state, including absence. Observe a full reconciliation and stable readiness. Leave a previously paused owner paused.
- Compare process start times with gate activation. If recovery requires a new sidecar probe, capture previous logs and confirm rollout authorization and image availability. On the selected cluster use `kubectl rollout restart deployment/"$DEPLOY"` with explicit config, context and CSI namespace, then `kubectl rollout status` with a deadline. Verify new pod UIDs, readiness, leader, build, capabilities and the original operation. Check `--manual deployment` for single-node and recovery constraints.

### vCenter service recovery

In the verified appliance shell, inspect `service-control --help` and `vmon-cli --help`. Identify the precise service for this release from the feature instructions and observed health. The WCP service can control capability propagation. A PBM or CNS failure alone does not establish that any service needs a restart.

1. Check the specific service with `service-control --status "$SERVICE"` or its documented vMon equivalent. Record original state, dependencies, expected outage, endpoint health and active tasks. Preserve evidence. Check versions, privileges, configuration and transport first.
2. If a targeted restart is required and authorized, use the supported command for that service, for example `service-control --restart "$SERVICE"` or `vmon-cli --restart "$VMON_ID"` where available. Confirm the exact service identifier for the selected tool. Do not restart all services. Do not start a deliberately stopped component or mask the failure being tested.
3. On a disconnect or timeout, reconnect to the same verified VC, check status, endpoint readiness and in-flight operations before deciding on another action. If startup failed, inspect the failing dependency and relevant time-bounded logs, undo the run's config change when safe and recover only the affected service. Keep unaffected checks moving.
4. Reestablish authorized API sessions, verify VC identity and both cluster contexts, check effective feature values and retry the original read or reconciled operation. A running process alone cannot demonstrate recovery.
