## Prepare a Supervisor namespace and expose storage

Use the vCenter namespace service for a Supervisor namespace. A Kubernetes namespace inside a Guest is a separate object. Map the Guest to its Supervisor namespace before assigning storage. Reuse an authorized namespace with the right access, policy and headroom unless setup itself is being tested. Record namespace UID, Supervisor identity, policy IDs, limits and current usage. Check whether a policy applies to all intended zones with `--manual spbm-api`.

### Authenticate and select the namespace

Use `withVC` from `--manual cns-api` with a trusted endpoint, typed API identity and a bounded context. In the verified VC callback create a separate `rc := rest.NewClient(vc)` from `github.com/vmware/govmomi/vapi/rest`. Call `rc.Login(ctx, user)` with the authorized in-memory `*url.Userinfo`, check the result and arrange `rc.Logout` with a fresh bounded context on exit. Do not log the session or assume a SOAP login establishes REST access. Leave borrowed clients open.

Use `m := ns.NewManager(rc)` and `m.ListNamespaces(ctx)`. Read the exact namespace with `m.GetNamespace(ctx, name)`. Verify the cluster, configuration status, permissions and storage specs. Resolve the correct cluster ID from the target Supervisor inventory. Compare `go doc github.com/vmware/govmomi/vapi/namespace.Manager` with the active API. The example below targets the cluster-based instances API. For Supervisor-based v2, zones or required network settings, use the matching create and read types for that build. Avoid writing a partial older representation over newer state.

- **Creation.** For an approved new namespace, confirm absence and use `m.CreateNamespace(ctx, ns.NamespacesInstanceCreateSpec{Cluster: clusterID, Namespace: name, StorageSpecs: desired})` with required VM classes and content libraries where applicable. Record the returned state. Wait for successful configuration, the corresponding Kubernetes namespace UID and effective user access. A create timeout requires a read before any retry.
- **Existing namespace.** Preserve every unrelated assignment, limit, VM Service setting and access rule. Resolve profile IDs from SPBM. The [storage specification](https://developer.broadcom.com/xapis/vsphere-automation-api/latest/data-structures/Vcenter%20Namespaces%20Instances%20StorageSpec/) expresses limits in MiB. A missing limit is unlimited. For 10 GiB use `amount := int64(10 * 1024)`. Never silently remove or lower a quota. Check requested and consumed capacity including snapshots, restored volumes and VM disks.
- **UI alternative.** Workload Management → Namespaces → Create Namespace or the target namespace's **Edit Storage** can achieve the same setup when the API method is unavailable. Verify the result by reading it back. Leave an API-specific test blocked or failed if the API itself was the subject.

### Change only storage assignments

Use the following block as a separate Go file alongside the shared VC example and task-specific main. The [namespace update](https://developer.broadcom.com/xapis/vsphere-automation-api/latest/data-structures/Vcenter%20Namespaces%20Instances%20UpdateSpec/) accepts a partial object. Send only `storage_specs` with the complete intended policy list. Prefer an isolated namespace or exclusive change window. The fresh comparison detects intervening edits before the read, but the subsequent PATCH is not atomic with it. If concurrent changes cannot be excluded, coordinate them first.

```go
package main

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"regexp"

	ns "github.com/vmware/govmomi/vapi/namespace"
	"github.com/vmware/govmomi/vapi/rest"
)

func policyLimits(specs []ns.StorageSpec) (map[string]*int64, error) {
	out := make(map[string]*int64)
	for _, s := range specs {
		_, duplicate := out[s.Policy]
		if duplicate || s.Policy == "" || (s.Limit != nil && *s.Limit < 0) {
			return nil, errors.New("invalid or duplicate storage policy")
		}
		out[s.Policy] = s.Limit
	}
	return out, nil
}

func changeStorage(ctx context.Context, rc *rest.Client, name, clusterID string,
	before, after []ns.StorageSpec) error {
	if !regexp.MustCompile("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$").MatchString(name) ||
		clusterID == "" || after == nil {
		return errors.New("check namespace, cluster and intended policy list")
	}
	old, err := policyLimits(before)
	if err != nil {
		return err
	}
	next, err := policyLimits(after)
	if err != nil {
		return err
	}
	current, err := ns.NewManager(rc).GetNamespace(ctx, name)
	if err != nil {
		return err
	}
	actual, err := policyLimits(current.StorageSpecs)
	if err != nil {
		return err
	}
	if current.ClusterId != clusterID || !reflect.DeepEqual(old, actual) {
		return errors.New("namespace target or assignments changed, reconcile before writing")
	}
	if reflect.DeepEqual(actual, next) {
		return nil
	}
	resource := rc.Resource("/api/vcenter/namespaces/instances").WithSubpath(name)
	body := map[string][]ns.StorageSpec{"storage_specs": after}
	return rc.Do(ctx, resource.Request(http.MethodPatch, body), nil)
}
```

Use an independent copy of the baseline. To add a missing policy make `desired := append([]ns.StorageSpec{}, before...)` and append `ns.StorageSpec{Policy: policyID, Limit: &amount}`. For an approved limit change replace only the matching entry's pointer in the copy. Review the delta. An explicit empty slice removes every assignment and is appropriate only for verified restoration of a previously empty test namespace.

Call `changeStorage(ctx, rc, name, clusterID, before, desired)`. Even on success, poll `GetNamespace` with a deadline. Check status and compare `policyLimits` for actual versus desired, including missing and extra entries. On timeout or conflict, read both systems, determine what took effect and replan the remaining delta. Never replay a stale list.

### Verify StorageClass, quotas and VACs

Run with the Supervisor context first and repeat the applicable checks in the Guest. For a missing API, distinguish unsupported version, disabled feature and missing permission.

```sh
kubectl --kubeconfig "$CFG" --context "$CTX" api-resources --api-group=storage.k8s.io
kubectl --kubeconfig "$CFG" --context "$CTX" get sc -o json |
  jq '.items[] | select(.provisioner=="csi.vsphere.vmware.com") | {name:.metadata.name,parameters}'
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$NS" get resourcequota
kubectl --kubeconfig "$CFG" --context "$CTX" api-resources | grep -i storagepolicy
kubectl --kubeconfig "$CFG" --context "$CTX" get volumeattributesclasses -o json |
  jq '.items[] | select(.driverName=="csi.vsphere.vmware.com") | {name:.metadata.name,parameters}'
```

1. Query discovered StoragePolicyQuota and StoragePolicyUsage resources in the namespace. Match policy ID, allocation, usage and available capacity. A cluster-wide class listing alone does not grant namespace access. For provisioning verify a test PVC binds and reaches the correct CNS policy.
2. Check `--manual feature-gates` and the served VAC API. On Supervisor match `storagepolicyid` to the profile ID. On Guest resolve `svstorageclass` and `svvolumeattributesclass` to Supervisor names. Check the exact keys in `pkg/csi/service/common/constants.go`. Do not infer mappings by similar names.
3. Prefer managed classes. If the test expects automatic class creation, investigate missing classes through the policy controller, events and logs. Manually creating one would mask that failure. For an explicitly authorized custom VAC on a supporting cluster, use a unique name and the correct mapping. This example builds a **Guest** v1 VAC. For a supported custom Supervisor VAC use `storagepolicyid` and the verified profile ID instead.

```sh
jq -n --arg name "$VAC" --arg target "$SUPERVISOR_VAC" \
  '{apiVersion:"storage.k8s.io/v1",kind:"VolumeAttributesClass",metadata:{name:$name},
    driverName:"csi.vsphere.vmware.com",parameters:{svvolumeattributesclass:$target}}' |
  kubectl --kubeconfig "$CFG" --context "$CTX" create --dry-run=server -f -
```

After validating, repeat without dry-run if authorized. Record the UID. Treat classes as immutable. For a modification test on a disposable PVC, patch only `spec.volumeAttributesClassName` with UID and resourceVersion preconditions. For Guest tests change the Guest claim and observe the Supervisor claim. For a policy sync test, let the sweep perform this patch.

For an ordinary policy change, use a fresh read of the run-owned bound claim with the recorded `PVC_UID`. Verify the old requested and current class agree and that the new class resolves to a different target policy before changing it. The JSON Patch `add` operation sets a single object field whether absent or present.

```sh
set -eu
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$NS" get pvc "$CLAIM" -o json |
  jq -e --arg uid "$PVC_UID" --arg target "$TARGET_VAC" '
    select(.metadata.uid==$uid and .metadata.deletionTimestamp==null and
           .status.phase=="Bound" and .status.modifyVolumeStatus==null and
           .spec.volumeAttributesClassName==.status.currentVolumeAttributesClassName and
           $target!="" and .spec.volumeAttributesClassName!=$target) |
    [{op:"test",path:"/metadata/uid",value:$uid},
     {op:"test",path:"/metadata/resourceVersion",value:.metadata.resourceVersion},
     {op:"add",path:"/spec/volumeAttributesClassName",value:$target}]' > "$RUN_DIR/vac.patch"
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$NS" patch pvc "$CLAIM" \
  --type=json --patch-file "$RUN_DIR/vac.patch" --dry-run=server -o name
```

Repeat the approved patch without dry-run. Confirm the requested and current VAC each match the specific target for that cluster, modification status clears and StorageClass stays unchanged. Use `--manual reporting` for target checks. Verify the same CNS volume ID has the new policy and expected compliance. Record events and data integrity where requested. For stalls follow the migration checks in `--manual troubleshooting`.

### Clean up

Remove test consumers and claims first, check reclamation and quota release, then delete only unused run-created custom classes. Re-read namespace UID and policy list. Remove just the run-added assignment or restore its original limit if the current value is still the run's. Preserve unrelated changes. Verify restoration before deleting any SPBM profile. Use `m.DeleteNamespace(ctx, name)` only for an empty, verified run-owned namespace with authorized removal. Confirm absence on both sides. Never delete a shared namespace to fix a quota problem.
