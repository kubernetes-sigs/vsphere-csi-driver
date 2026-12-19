# Volume lifecycle and durable ownership

Start with the flavor's controller, [create helpers](../../../../../pkg/csi/service/common/common_controller_helper.go), [volume manager](../../../../../pkg/common/cns-lib/volume/manager.go) and [operation store](../../../../../pkg/internalapis/cnsvolumeoperationrequest). Record the request key, chosen vCenter, task reference, actual volume ID and first durable evidence for each. A task reference is meaningful in its originating vCenter.

## Provision, clone and restore

- **Lose placement after creation.** CNS accepts CreateVolume but the datastore lookup times out. Retry from a fresh process while another vCenter is healthy. Can the original volume be recovered before submitting elsewhere? Check [placement recovery tests](../../../../../pkg/common/cns-lib/volume/create_volume_placement_recovery_test.go) for same and different vCenters, retained IDs and the distinction between a transient lookup failure and unusable placement.
- **Compare retry intent.** Reuse a request name with a different capacity range, content source, accessibility requirement or capability. Determine which parameters are significant under the [CSI contract](https://github.com/container-storage-interface/spec/blob/master/spec.md#createvolume). Trace the original result through cache eviction and operation-record cleanup. Check whether retry charges quota or allocates storage twice.
- **Exercise fallback.** Request a linked clone, force a full copy and lose the response. Compare the actual backing dependency with returned context, [Guest source validation](../../../../../pkg/csi/service/common/linkedclone.go) and [syncer repair](../../../../../pkg/syncer/pvcsi_linkedclone.go). Try expansion and source snapshot deletion after restart. Conversely, ensure a still-dependent clone cannot lose its source through another binding or reclaim policy.
- **Restore across ownership changes.** Separate a source snapshot's readiness and identity from the target's successful registration. Recreate the source name or remove prerequisites after the backend succeeds. Check persisted results and owner UID before retry, then follow [snapshot accounting](accounting.md).

## Import and unregister

Trace [registration](../../../../../pkg/syncer/cnsoperator/controller/cnsregistervolume), [task tracking](../../../../../pkg/syncer/cnsoperator/controller/cnsregistervolume/tasktracker.go) and [unregistration](../../../../../pkg/syncer/cnsoperator/controller/cnsunregistervolume) through PV creation, PVC binding, status and finalizers.

- When a PVC supplies a data source, compare requested bytes, rounded MiB and backend disk size before advertising capacity. Inspect `validatePVCCapacityMatchesBackendFCD` and its [boundary tests](../../../../../pkg/syncer/cnsoperator/controller/cnsregistervolume/cnsregistervolume_controller_test.go). Try a disk larger than requested and a request just above the disk. The allowed rounding direction is specific to that path.
- Block submission, observation and result retrieval independently. Fail status persistence after a successful task, delete the VM or namespace, then resume. Check capacity slots, durable result retrieval, pre-existing PV ownership and [restore tests](../../../../../pkg/syncer/cnsoperator/controller/cnsregistervolume/restore_async_test.go). A worker returning frees only that worker.
- Remove the PVC, PV, CNS registration and backing disk one at a time. Ask what should remain under Retain, unregister and physical deletion. Missing CNS metadata cannot prove the Kubernetes objects disappeared. Identify how the next owner discovers survivors. Check [cleanup eligibility](../../../../../pkg/syncer/cnsoperator/manager/cleanupcustomresources.go) before reporting loss of a failed request.

For shared task handling, follow [observer lifetime](runtime.md). For placement after fallback, check [accessibility](placement.md).
