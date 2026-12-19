# Policy changes, sweeps and encryption

Trace the requested [VolumeAttributesClass](https://kubernetes.io/docs/concepts/storage/volume-attributes-classes/) (VAC), effective PVC status, backend policy and accounting association separately. Inspect the mutable parameters sent by the [resizer](https://github.com/kubernetes-csi/external-resizer/blob/master/pkg/modifycontroller/modify_volume.go) and the actual CSI flavor. In Guest, follow the target Supervisor VAC through [pvCSI](../../../../../pkg/csi/service/wcpguest/controller.go), Supervisor PVC, Supervisor resizer, [migration watcher](../../../../../pkg/syncer/storage_policy_migration_watcher.go) and [volume info](../../../../../pkg/internalapis/cnsvolumeinfo).

## Change the target twice

For current policy A, request B, then C before B settles. Deliver late success or Infeasible for B, then delete or recreate the PVC. Which [status target](https://github.com/kubernetes/api/blob/master/core/v1/types.go), UID and operation does each result describe? A Bound claim or a condition for B cannot settle C. Verify the eventual Guest result, backend policy and [accounting](accounting.md) after a lost patch reply.

Inspect [policy selection](../../../../../pkg/common/cns-lib/crypto/util.go) and the [BYOK PVC reconciler](../../../../../pkg/syncer/byokoperator/controller/persistentvolumeclaim/persistentvolumeclaim_controller.go).

- Pause between backend policy change and status propagation. An early re-key using an obsolete profile could undo the migration. Compare absent status, pending, effective and rejected targets with the mutability gate on and off. Identify the event that resumes deferred work.
- Attach or detach during that pause. Compare batch annotations, the legacy protection finalizer and pre-upgrade PVCs. Verify when VM Operator owns encryption and when the detached-volume controller may act. Compare [clone admission](../../../../../pkg/syncer/admissionhandler/validatepvccrypto.go) with detached-volume reconciliation. An unsettled source policy can also make a clone eligibility decision stale.
- Reconcile twice with a provider-generated key and then an explicit key ID. A missing requested key ID permits an existing key from the requested provider on this path. Count backend reconfigurations and test a different provider.

## Follow a Supervisor policy sweep

Start at [registration and arbitration](../../../../../pkg/syncer/cnsoperator/controller/cnsvolumepolicysync/controller.go), then [classification](../../../../../pkg/syncer/cnsoperator/controller/cnsvolumepolicysync/classify.go), [modification](../../../../../pkg/syncer/cnsoperator/controller/cnsvolumepolicysync/modify.go) and [tracking](../../../../../pkg/syncer/cnsoperator/controller/cnsvolumepolicysync/track.go). Check the actual switch for Guest participation. Recognition of Guest metadata alone does not enable modification.

- Compare a [scoped scan](../../../../../pkg/syncer/cnsoperator/controller/cnsvolumepolicysync/scan.go) with a cluster-wide scan. Use duplicate IDs, an unmatched ID and an empty candidate set. Count cached PV visits separately from CNS batches. An empty scoped query must never become an unbounded backend query.
- Compare [attachment sources](../../../../../pkg/syncer/cnsoperator/controller/cnsvolumepolicysync/attach.go) at scan and immediately before modification. Try an attachment visible only in a VM spec, PodVM VolumeAttachment, batch or legacy record. Count per-namespace lists repeated per item.
- Race two sweeps across stale caches and leadership change. Compare live eligibility with the scan result after a new attachment, policy edit or namespace deletion. Verify dry run leaves PVCs untouched and skipped items have a reason.
- Stop after persisting InProgress, after sending the PVC patch and after it commits without a reply. On restart, distinguish an unsent change from a request that may still commit. Find evidence of ownership or a version change that prevents a late write. Check concurrency slots before starting another item.
- Give a worker the right number of items with one stale InProgress entry whose live state is terminal. Reconcile with a current parent and unchanged PVC. What prevents replay of a finished item? Test the status transition reply and the PVC patch reply separately. Count both durable starts and PVC effects with one available slot.
- Remove an item mid-batch. Account separately for successes, failures, overtaken requests, missing records and still-running modifications. Check [recovery tests](../../../../../pkg/syncer/cnsoperator/controller/cnsvolumepolicysync/controller_test.go), status totals, finalizer cleanup and whether one sweep can erase a later owner's hint.
