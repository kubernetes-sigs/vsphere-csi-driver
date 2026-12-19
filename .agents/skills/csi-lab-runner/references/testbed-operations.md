## Testbed operations

### Choose the storage path

| Flavor | What to inspect |
| --- | --- |
| Supervisor (Workload) | Managed CSI controller, namespace policy and quota, Spherelet mounts, VM and CNS state |
| VKS (Guest) | Guest controller and node plugin, corresponding Supervisor objects and underlying CNS volume |
| Vanilla | Self-managed driver and node plugin. Use the Vanilla manifests and suite only for an explicitly requested Vanilla target. |

For PVC-backed Guest storage, use the Guest PV's CSI volume handle as the Supervisor PVC name in the Guest's Supervisor namespace. Follow that PVC to its bound PV and use the **Supervisor** PV handle for CNS. Check the backing type first. Guest NFS can use a different path.

Use `--manual cns-api` for direct vCenter CNS operations and independent backend checks. For a PVC or VolumeSnapshot test, issue the request through Kubernetes and correlate its result with CNS. A direct backend create alone cannot establish that the CSI provisioner or snapshotter worked.

### Prepare isolated resources

1. Check effective prerequisites using `--manual feature-gates`. Select or create a compatible policy using `--manual spbm-api`. Use `--manual namespace` for Supervisor namespace setup, assignments, quota and class mappings. Check authorization before shared changes.
2. Select a class for `csi.vsphere.vmware.com`. Check topology, volume binding mode, reclaim policy, access modes and expansion support. Check snapshot API discovery and the intended snapshot class before snapshot tests.
3. Give each run unique names and a run label. Track created object UIDs privately. Use `create` for new resources so collisions fail. An existing object with the same name is never evidence of ownership.

```sh
kubectl --kubeconfig "$CFG" --context "$CTX" get storageclass
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$NS" get resourcequota
kubectl --kubeconfig "$CFG" --context "$CTX" -n "$NS" get pvc
kubectl --kubeconfig "$CFG" --context "$CTX" get pv -o json |
  jq -r '.items[] | select(.spec.csi.driver=="csi.vsphere.vmware.com") | .metadata.name'
```

### Exercise the request

- **Provision and mount.** In vCenter use Namespace → Resources → Volume Service for volumes and snapshots, or create a PVC with the selected class. For `WaitForFirstConsumer`, schedule an appropriate consumer before waiting for binding. Check claim UID, PV claim reference, driver, capacity and backing volume. A mount test also needs a successful write and read of a unique marker.
- **VM attachment.** In Resources → Virtual Machine Service select the test VM and attach the claim. Check the VM volume status, corresponding attachment objects and backing device. Detach and verify release before deletion. A Supervisor does not use the Guest CSI node DaemonSet for mounts.
- **Block expansion.** Use an expandable class and a fresh bound claim. Record capacity and a data marker. Check online expansion support and detach first for offline expansion. Increase only the storage request. Check PV and PVC capacity, resize conditions, filesystem size after mounting and marker integrity. For raw block measure device capacity instead. For Guest verify Supervisor capacity and CNS separately. A shared PVC cannot be shrunk to undo the test.
- **Guest file expansion.** Check the tested branch and backing. For File Volume Service verify Supervisor PVC and share capacity. Direct NFS can acknowledge the size without changing export quota. Legacy CNS file volumes can reject expansion. Use the applicable expectation.
- **Snapshot and restore.** Record a marker, quiesce the test workload if consistency requires it, take the snapshot and await `readyToUse`. Restore a separate PVC and verify the original marker there. Respect the snapshot deletion policy.

Use fresh reads with a finite deadline appropriate for the operation. Collect events and component logs before deleting objects or replacing pods. See `--manual reporting` for cleanup.

### Exercise VM Service and PVC attachment

Verify the Supervisor namespace, served VirtualMachine schema, class entitlement, accessible image, network, VM quota and storage policy. Check `kubectl explain virtualmachine.spec.volumes` with explicit context and API version. Compare `tests/e2e/vmservice_vm/vmservice_utils.go` and `tests/e2e/vmservice_utils.go`. Choose a supported version, such as `vmoperator.vmware.com/v1alpha3` only where served. For a new VM with one test claim use this pattern after checking required fields.

```sh
jq -n --arg api "$VM_API" --arg vm "$VM" --arg class "$VM_CLASS" \
  --arg image "$VM_IMAGE" --arg sc "$SC" --arg claim "$PVC" \
  '{apiVersion:$api,kind:"VirtualMachine",metadata:{name:$vm},
    spec:{powerState:"PoweredOn",className:$class,imageName:$image,storageClass:$sc,
          volumes:[{name:$claim,persistentVolumeClaim:{claimName:$claim}}]}}' |
  kubectl --kubeconfig "$CFG" --context "$CTX" -n "$NS" create --dry-run=server -f -
```

For an authorized VM creation, repeat without dry-run and record the UID. For hot attachment to an existing approved test VM, check disk and power requirements, verify the PVC is available and append one unique volume to `/spec/volumes/-` using JSON Patch tests for UID and resourceVersion. If the array is absent, add it with just the new entry after the same checks. Preserve unrelated disks. Never change the attachment underneath VM Service via direct CNS calls.

Poll VM conditions, power and `status.volumes` for the selected name, `attached` and disk identity. Correlate the PVC, PV, corresponding CnsNodeVmAttachment where used, VM device and CNS backing. Test guest I/O if requested. For detach, quiesce and unmount first. Re-read the VM and locate the exact volume by name and claim. Test its current entry, UID and resourceVersion before removing just that index. Verify the device and attachment clear before removing a run-owned VM and claim.
