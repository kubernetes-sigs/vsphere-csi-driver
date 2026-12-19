# Volume discovery, file access and health

For [Guest ListVolumes](../../../../../pkg/csi/service/wcpguest/controller.go), start with the Guest PV ownership set. Trace each entry through classification and publication evidence. Check the other flavors independently. Do not transfer a Guest-specific inference to a backend inventory scan.

| Backing | Evidence to inspect | Distinguishing case |
| --- | --- | --- |
| Guest block | Supervisor VM volume status and the attach predicate | Plain and detaching aliases coexist. Verify deduplication, multiple attached nodes and an owned volume without a published node. |
| Legacy file | Completed, non-deleting [CnsFileAccessConfig](../../../../../pkg/syncer/cnsoperator/controller/cnsfileaccessconfig) for the right VM and volume | Add a failed or deleting record and another tenant's VM. Check that neither contributes a false publication. |
| File Volume Service (FVS) | Supervisor PVC classification, gate and Guest VolumeAttachment | PV name differs from handle. The echoed attachment cannot independently detect backend drift. |
| Direct Guest NFS | Guest driver, handle and VolumeAttachment | Verify no Supervisor lookup is required for a direct mount. Check pre-existing static bindings too. |

## Exercise a real listing client

- Fail a required source after ownership is known. Contrast no owned volumes, only file volumes and owned block volumes with an empty VM inventory. Follow missing entries, nil status and explicit empty published nodes into the attacher's reconciliation. Check [Guest tests](../../../../../pkg/csi/service/wcpguest/controller_list_volumes_test.go) before assuming every empty result is unsafe.
- Drop the last response and replay the same issued token with the same page size. Start a concurrent listing, restart the process and then present a stale token. Verify stable order within the active generation and an explicit restart for invalid tokens. The [CSI ListVolumes contract](https://github.com/container-storage-interface/spec/blob/master/spec.md#listvolumes) specifies Aborted for invalid tokens. Guest replay within a generation is a driver behavior.
- Count inventory calls per listing and per page. Price the initial build under the pagination lock, retained entries, issued indexes and repeated rebuilds under contention. Verify the block-only path avoids unneeded file inventories.

## Change one consumer of a shared service

For legacy access, put two VMs behind one translated IP. Delete one VM, change the other's IP and retry after an ACL update succeeds but bookkeeping fails. Compare CNS permissions with the persisted client set before removing the last grant. Distinguish the FVS bypass.

For [Guest NFS](../../../../../pkg/csi/service/wcpguest/nfsdriver), resolve templates across namespaces and clusters sharing an export. Recreate a claim under the same name. Verify clone and restore use the right directory. Then mix a volume created before upgrade with one created afterward.

- Decode both handles to actual paths. Distinct paths can still overlap when one is a parent. Check [static PV protection](../../../../../pkg/csi/service/wcpguest/nfsvolume.go) and test that deleting or archiving either preserves the other's content.
- Add a directory level near the [cleanup depth limit](../../../../../pkg/csi/service/wcpguest/nfsdriver/utils.go). Retry after data removal succeeds and ancestor cleanup fails. Check the result on already absent parents.
- Disable Guest NFS after provisioning. Distinguish gated create and delete operations from the ability to mount, unmount and report stats for existing volumes.

For [probes](../../../../../pkg/syncer/guest_nfs_probe.go) and [health fan-out](../../../../../pkg/syncer/guest_nfs_volume_health.go), fail one endpoint shared by many claims. Count distinct probes, retry delay, pass deadline and resulting writes. A reachable server may still have an unusable export. Verify what the health signal promises and how recovery clears stale reports.
