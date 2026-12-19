# Where CSI operations cross components

Code anchors below were checked at `daaa497c`. Confirm the flavor, backing type, capability and installed versions at the reviewed head. Use the links to start a trace, then search by symbol and persisted key to find the other writers. Return to the [checklist](review-checklist.md) for failure tests.

## Start at the caller

```mermaid
flowchart LR
    G[Guest PVC] --> GP[Guest provisioner] --> GC[pvCSI]
    GC -->|PVC-backed create| S[Supervisor PVC]
    S --> SP[Supervisor provisioner] --> W[WCP controller]
    V[Vanilla PVC] --> VP[Vanilla provisioner] --> VC[Vanilla controller]
    W --> M[Volume manager]
    VC --> M
    M --> C[vCenter and CNS tasks]
    GC -->|Direct Guest NFS| N[NFS service]
    C -.->|task result| M
```

[Driver startup](../../../../cmd/vsphere-csi/main.go) and [GetController](../../../../pkg/csi/service/driver.go) route CSI calls to [Vanilla](../../../../pkg/csi/service/vanilla/controller.go), [Supervisor or WCP](../../../../pkg/csi/service/wcp/controller.go) or [Guest or pvCSI](../../../../pkg/csi/service/wcpguest/controller.go). Compare the same RPC across implementations before changing a shared helper. Verify the actual sidecars and service accounts in [manifests](../../../../manifests).

For a Guest PVC-backed volume, trace **Guest PVC UID → Guest PV → Guest CSI handle (Supervisor PVC name) → bound Supervisor PV → Supervisor CSI handle → CNS volume in its vCenter**. Record both namespaces, ClaimRef UIDs and driver names. The Guest handle alone cannot identify the backing disk. A PV UID, VM name, VM volume alias, node UUID, disk UUID and snapshot ID each serve different lookups. Check [Guest NFS isolation tests](../../../../pkg/csi/service/wcpguest/nfs_supervisor_isolation_test.go) before applying this route to another backing type.

## Follow independent writers

```mermaid
flowchart TD
    U[User, sidecar or controller] --> K[Kubernetes API]
    K <-->|admission request and response| A[Webhook]
    K -->|list and watch| I[Informers and queues]
    I --> E[Metadata handlers]
    I --> R[CNS Operator reconcilers]
    K -->|periodic inventory| F[Full sync]
    E --> B[CNS or Supervisor records]
    F --> B
    R --> B
    R -->|status and finalizers| K
    F -->|repair| K
    B -->|observed result| F
```

[Syncer startup](../../../../cmd/syncer/main.go) selects modes. Trace webhook startup separately from elected work. Check [operator initialization](../../../../pkg/syncer/cnsoperator/manager/init.go), [API readiness](../../../../pkg/apigate), [shared orchestrator](../../../../pkg/csi/service/common/commonco/k8sorchestrator/k8sorchestrator.go) and [informer lifecycle](../../../../pkg/kubernetes/informers.go). Identify the particular manager, factory and stop channel. A wait on a different factory proves nothing about this observer.

## Trace by operation

| Operation and handoff | State and recovery owner to inspect | Failure to exercise |
| --- | --- | --- |
| Provision, clone and restore | Provisioner calls CreateVolume. Follow placement and [volume manager](../../../../pkg/common/cns-lib/volume/manager.go) into the backend task. Where enabled, inspect [operation requests](../../../../pkg/internalapis/cnsvolumeoperationrequest) for replay. Compare [Guest identity checks](../../../../pkg/csi/service/common/linkedclone.go) and [Guest repair](../../../../pkg/syncer/pvcsi_linkedclone.go). | Lose a response after full-copy fallback. Reconcile from the original linked-clone request, then expand the target and delete the source snapshot. Verify dependency metadata everywhere. |
| Placement, zones and datastore changes | Follow [topology caches](../../../../pkg/csi/service/common/commonco/k8sorchestrator/topology.go), [placement](../../../../pkg/csi/service/common/placementengine), [node topology](../../../../pkg/syncer/cnsoperator/controller/csinodetopology) and [storage pool changes](../../../../pkg/syncer/storagepool). Compare chosen datastore against accessible topology and PV node affinity. | Remove a host mid-selection or update the PV but fail to annotate its PVC. Verify the next pass repairs the missing half. Count inventory queries per candidate. |
| Attach and detach | External attacher drives ControllerPublish/Unpublish. Trace direct attach or Guest VM spec and status, [legacy](../../../../pkg/syncer/cnsoperator/controller/cnsnodevmattachment) and [batch attachment](../../../../pkg/syncer/cnsoperator/controller/cnsnodevmbatchattachment) paths where active. Compare [attach intent](../../../../pkg/common/attachintent) with observed disk state. | Start detach during a snapshot or modification. Distinguish desired removal from actual detach, check both deleting records and residual status, and try the same claim name under a new UID. |
| File access and health | Guest file publish may use [CnsFileAccessConfig](../../../../pkg/syncer/cnsoperator/controller/cnsfileaccessconfig). Check the file volume service bypass separately from direct Guest NFS. For the latter follow [probe](../../../../pkg/syncer/guest_nfs_probe.go) and [health fan-out](../../../../pkg/syncer/guest_nfs_volume_health.go). | Drop one probe on a server shared by many claims. Count probes per distinct service, verify the retry window and check whether the observation measures server reachability or a particular export. |
| Stage, publish and expand on node | Kubelet calls the [node service](../../../../pkg/csi/service/node.go) and [OS-specific helpers](../../../../pkg/csi/service/osutils). Compare controller capacity, filesystem size, staging path and per-pod target. | Replay after a mount timeout, stack two mounts or use the wrong device at the expected path. Verify remaining consumers before unstage. Compare raw block, filesystem, Linux and Windows code paths. |
| Snapshot lifecycle | Trace VolumeSnapshot and content binding, snapshotter RPC, backend task, attach markers, finalizers and [admission](../../../../pkg/syncer/admissionhandler). Follow source protection into delete and restore. | Retry after an ambiguous backend response. Check marker lifetime, readiness, pagination, reclaim policy and whether an actual clone still requires its source. |
| Resize and change policy | External resizer calls the applicable controller. For Guest policy modification follow the Supervisor PVC and VolumeAttributesClass through the Supervisor resizer, [migration watcher](../../../../pkg/syncer/storage_policy_migration_watcher.go) and [volume info](../../../../pkg/internalapis/cnsvolumeinfo). | Change desired policy while the earlier RPC is pending. Correlate completion with the correct operation and compare requested, current and backend values. A bound claim alone cannot prove success. |
| Policy sweep | [Policy sync](../../../../pkg/syncer/cnsoperator/controller/cnsvolumepolicysync) selects candidates, persists items, checks live eligibility, modifies and tracks them. Compare [API types](../../../../pkg/apis/cnsoperator/cnsvolumepolicysync) with [installed schema sources](../../../../pkg/apis/cnsoperator/config). | Race two sweeps, expire cache sync, or delete a namespace during modification. Account for unknown in-flight work. Verify whether Guest participation is implemented at the target revision before assuming it. |
| Metadata, health and drift | [Event handlers](../../../../pkg/syncer/metadatasyncer.go) and [full sync](../../../../pkg/syncer/fullsync.go) compare different snapshots. [Guest full sync](../../../../pkg/syncer/pvcsi_fullsync.go) and [CnsVolumeMetadata](../../../../pkg/syncer/cnsoperator/controller/cnsvolumemetadata) cross cluster boundaries. | Reorder add, delete and a partial inventory pass. Check cluster ownership, retained volumes and label preservation. Count calls at full inventory scale and on a no-change pass. |
| Quota and reservation | Compare [quota reconciliation](../../../../pkg/syncer/storage_policy_quota_reconciler.go), [snapshot usage](../../../../pkg/syncer/spu_snapshot_reconciler.go), pending operation records and volume info. Identify who writes each status field. | Deliver a delayed callback after full sync, change inventory on conflict or remove a reservation mid-scan. Assert the sum after convergence and preserve independent writers' fields. |
| Registration and unregister | Follow [register controller](../../../../pkg/syncer/cnsoperator/controller/cnsregistervolume), task tracker, PV/PVC binding and [unregister controller](../../../../pkg/syncer/cnsoperator/controller/cnsunregistervolume). Separate removal of a Kubernetes record from deletion of storage. | Crash after CNS success but before status, retry with persisted result, then delete the request. Check ownership, task slots, reclaim behavior and cleanup ordering. |

## Shared bottlenecks

Follow [vCenter connection state](../../../../pkg/common/cns-lib/vsphere/virtualcenter.go) and [CNS client creation](../../../../pkg/common/cns-lib/vsphere/cns.go) across the manager, config reload and session repair. Record which lock protects which pointer, how long I/O can hold it and when the old client becomes unusable. A client captured for one attempt can be stale for the next.

For asynchronous tasks follow [submission](../../../../pkg/common/cns-lib/volume/async_create.go), [ListView](../../../../pkg/common/cns-lib/volume/listview.go) and [task tracking](../../../../pkg/syncer/cnsoperator/controller/cnsregistervolume/tasktracker.go). Separate the lifetime of a worker, subscription, backend task, capacity slot and stored result. Simulate a slow registration, lost session and delayed result consumer separately. Compare the [registration design](../../../../spec/async-cnsregistervolume-reconcile/design.md) and [recovery design](../../../../spec/listview-task-recovery/design.md) with the actual implementation.
