# Attachment, detachment and snapshot protection

Trace the external attacher through [Guest VM spec and status](../../../../../pkg/csi/service/wcpguest/controller.go) or [Supervisor attachment](../../../../../pkg/csi/service/wcp/attachment.go). Compare [legacy](../../../../../pkg/syncer/cnsoperator/controller/cnsnodevmattachment) and [batch](../../../../../pkg/syncer/cnsoperator/controller/cnsnodevmbatchattachment) writers. Keep the requested attachment, intent annotation, actual disk, VM status and VolumeAttachment status separate.

## Race the two decisions

For [Supervisor snapshot protection](../../../../../pkg/csi/service/wcp/controller_snapshot_protection.go), identify the gate, source PVC UID, disk mode and per-content marker. Verify the snapshotter supplies the content name. The [upstream snapshotter option](https://github.com/kubernetes-csi/external-snapshotter/blob/v8.2.0/cmd/csi-snapshotter/main.go) is optional. Check the actual [Supervisor image and arguments](../../../../../manifests/supervisorcluster/1.28/cns-csi.yaml), including vendor changes.

| Order to force | Decision to inspect | Observable test |
| --- | --- | --- |
| Snapshot reads first, attach writes first | Does the marker patch re-evaluate [intent](../../../../../pkg/common/attachintent) on conflict and refuse a replacement PVC? | Compare dependent, independent and unknown disk modes. Distinguish a policy rejection from state that needs a retry. |
| Marker wins, attachment arrives, snapshot response is lost | Does the same admitted operation recognize its own marker while the conflicting attachment waits? | Replay that content, then a second content on the same PVC. Neither operation can remove the other's protection. |
| CNS accepts work, polling or bookkeeping fails | Which task actually failed? A prerequisite lookup failure cannot establish the snapshot's terminal state. Follow returned status into snapshotter cleanup and the attach controller's stale-marker check. | Lose the reply after creation at the snapshot limit. Inspect duplicate detection, retry, marker removal and eventual unblocking. |
| Upgrade begins with attached disks | Check [backfill](../../../../../pkg/syncer/cnsoperator/controller/attachbackfill) inventory, snapshot priority, delayed retries and workers holding items. | Drain the visible queue with a worker paused. Restart the leader around the completion write. Confirm admission never infers safety from an empty queue alone. |

Use the [admission races](../../../../../pkg/csi/service/wcp/controller_snapshot_admission_test.go), [CNS errors](../../../../../pkg/csi/service/wcp/controller_snapshot_cns_test.go) and [marker cleanup](../../../../../pkg/csi/service/wcp/controller_snapshot_marker_test.go) to challenge the sequence. Confirm the gate-off path independently.

## Follow the attachment after timeout

- Let the VM spec patch succeed and delay VM status past the RPC deadline. Delete or replace the requesting VolumeAttachment. Trace who cancels stale intent, whether the attacher retries and whether cleanup can remove a newer request. Compare [upstream error classification](https://github.com/kubernetes-csi/external-attacher/blob/v4.7.0/pkg/attacher/attacher.go) with the installed build.
- During detach distinguish an inaccessible VM from a deleted one. Check [inaccessible VM behavior](../../../../../pkg/csi/service/wcp/attachment_inaccessible_vm_test.go), residual status, reused node names and [identity repair](../../../../../pkg/syncer/attachment_identity_fullsync.go). Assert the right disk is detached and the surviving consumer stays attached.
- Switch from a blocking mode to a permissive one after losing observation of the old task. What proves it is safe to weaken persisted intent? Check both the reservation and completion writers on the target branch.
- In a batch, fail one disk while another succeeds and a third is still pending. Correlate aliases and backing IDs across spec, status and retries. Verify each finalizer, legacy key and slot follows its own outcome. Continue through [discovery](discovery-files.md) or [policy ownership](policy-encryption.md) when those readers change.
