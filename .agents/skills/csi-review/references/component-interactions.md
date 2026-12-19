# CSI component and operation index

Select guides by changed behavior. A helper, status field, annotation, gate or image can affect several operations. Follow each consumer even when its directory is unchanged. Anchors were checked on the driver tree at `58673154`. Confirm them at the reviewed revision.

## Identify the deployment

[Driver startup](../../../../cmd/vsphere-csi/main.go) and [controller selection](../../../../pkg/csi/service/driver.go) route RPCs. Verify [manifests](../../../../manifests), gates, sidecars and [syncer mode](../../../../cmd/syncer/main.go) separately.

| Entry | Follow the request | Identity that must survive |
| --- | --- | --- |
| [Vanilla](../../../../pkg/csi/service/vanilla/controller.go) | Sidecar → driver → volume manager → vCenter and CNS task | Driver, cluster, CSI handle, vCenter and backing volume. Check migration translation. |
| [Supervisor or WCP](../../../../pkg/csi/service/wcp/controller.go) | Sidecar or VM request → controller or CNS Operator → backend → status, protection and accounting writers | Namespace, claim UID, bound PV, policy, VM identity, task ID and generation. |
| [Guest or pvCSI](../../../../pkg/csi/service/wcpguest/controller.go) | Guest request → Supervisor resource → its controller and backend → Supervisor status → Guest response | For PVC-backed storage follow Guest PVC UID → Guest PV → handle naming a Supervisor PVC → bound Supervisor PV → CNS volume in its vCenter. Check both binding UIDs. |
| Direct Guest NFS | Guest driver → NFS server and export → node mount | Preserve the driver-specific handle and export path. [Isolation tests](../../../../pkg/csi/service/wcpguest/nfs_supervisor_isolation_test.go) show where Supervisor lookup is inappropriate. |

VM names, node IDs, volume aliases, disk UUIDs and handles serve different lookups. Identify each join. A name reused after deletion belongs to another lifetime.

## Choose every affected operation

| Trigger | Guide | Extend the trace when |
| --- | --- | --- |
| Create, restore, clone, delete, import, unregister | [Volume lifecycle](operations/volume-lifecycle.md) | A task outlives the request, a source stays protected or capacity is charged. |
| Affinity, host, zone, migration, storage pool, multiple vCenters | [Placement](operations/placement.md) | A scheduler, node or full sync reconstructs the decision. |
| Publish, detach, snapshot admission, intent, backfill, markers | [Attachment and snapshots](operations/attachment-snapshots.md) | Another attachment controller, clone or backup consumes the result. |
| ListVolumes, file access, File Volume Service, Guest NFS, health | [Discovery and file access](operations/discovery-files.md) | A sidecar reconciles attachments or an endpoint serves multiple claims. |
| Stage, mount, unpublish, resize, stats, OS utilities | [Node and resize](operations/node-resize.md) | Controller success precedes node work or a device has other consumers. |
| VolumeAttributesClass, policy sync, encryption class, re-key | [Policy and encryption](operations/policy-encryption.md) | Ownership changes on attach or quota moves. |
| Reservation, snapshot size, usage, deleted or restored inventory | [Accounting](operations/accounting.md) | Events and periodic recomputation can count the same capacity. |
| Metadata, informers, full sync, status patch, finalizer | [Reconciliation](operations/reconciliation.md) | Another writer can reconstruct or erase data after success. |
| Changed block tracking, snapshot metadata streams, backup services | [Backup](operations/backup.md) | Work crosses clusters, a long-lived stream or periodic repair. |
| Client, ListView, worker limits, configuration, schema, admission, upgrades | [Shared runtime and rollout](operations/runtime.md) | Include each operation using the changed dependency. |

## Follow the second writer

[Admission](../../../../pkg/syncer/admissionhandler) can accept a transition before [operators](../../../../pkg/syncer/cnsoperator/manager/init.go) can process it. [Informers](../../../../pkg/kubernetes/informers.go) and [orchestrator caches](../../../../pkg/csi/service/common/commonco/k8sorchestrator/k8sorchestrator.go) may observe different versions. Trace the persisted key through [events](../../../../pkg/syncer/metadatasyncer.go), [full sync](../../../../pkg/syncer/fullsync.go), deletion and restart. If no guide fits, apply the [common checks](review-checklist.md) to the actual callers, durable writes and recovery owner.
