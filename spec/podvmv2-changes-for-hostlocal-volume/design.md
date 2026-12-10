# PodVM v2: vSphere CSI changes for host-local volumes

Status: Implemented. Merged to vSphere CSI Driver `master` through
PRs #4457, #4475, #4481, #4459, #4442, #4491 and #4499, and to the Supervisor external-provisioner `vmware-6.3.0` branch.
Scope: Supervisor CSI (WCP flavor), PVCSI (guest flavor), the CSI syncer and admission webhook, and the
Supervisor external-provisioner
Builds on: [PodVM v2: vSphere CSI changes for zonal (shared) volumes](../podvmv2-changes-for-zonal-volume/design.md)

## 1. Summary

A host-local volume lives on a datastore that exactly one ESXi host mounts. Only a VM running on
that host can use it. Today a Supervisor host-local PV expresses this as `kubernetes.io/hostname`
node affinity, naming the dedicated ESXi Node that represents the host. PodVM v2 breaks that
representation in two ways:

1. **The Node name goes away.** When an ESXi host is upgraded, its dedicated Node is deleted, and
   the cluster's VirtualNode represents the host. A PV whose immutable affinity names the deleted
   Node can never be scheduled again.
2. **A VirtualNode cannot name a host.** It represents a whole vSphere cluster, so neither its name
   nor its topology identifies the one host that can use a host-local volume.

This design replaces Node names with **physical ESXi host MoIDs** wherever a host-local volume's
location is stored or transported:

- **Supervisor PV:** zone-only node affinity, plus the host pin
  `cns.vmware.com/podvm-host-pinned: <host MoID>`, written in the initial PV Create.
- **VKS (guest) topology:** `topology.csi.vmware.com/host` carries the host MoID, not a Supervisor
  Node name.
- **Direct PodVM WFFC on a VirtualNode:** the committed host comes from the scheduler's
  `PodVMPlacement` before the PodVM exists.

The new contract applies only when **HostLocalStorage and PodVM v2 are both enabled** (section 5).
With HostLocalStorage alone, every host-local path keeps its existing behavior (section 2). With
both features enabled, the contract applies whether or not any VirtualNode exists yet. So host-local
PVs created with both features survive the later ESXi-to-VirtualNode transition without an affinity
migration.

The contract is necessary but not sufficient. Zone-only affinity lets the scheduler pick any host in
the zone. Platform placement must honor the pin before the two features are enabled together.

Shared/zonal volumes are unchanged. The zonal design covers them.

## 2. Background: host-local storage with HostLocalStorage alone

```text
 VKS guest                                  Supervisor
 ┌──────────────────────────┐               ┌───────────────────────────────────────────┐
 │ Node worker-a            │  PVCSI        │ PVC (requested-topology annotation)       │
 │   zone=zone-1            │ ───────────▶  │   [{zone: zone-1,                         │
 │   csi.vmware.com/host=   │  translate    │     kubernetes.io/hostname: esx-node-21}] │
 │     esx-node-21          │  host key →   │                                           │
 │ (Supervisor Node name)   │  hostname     │ PV affinity: zone-1 AND hostname=         │
 └──────────────────────────┘               │              esx-node-21                  │
                                            └───────────────────────────────────────────┘
                                                      │ 1:1
                                                 ESXi host-21 (host-local datastore)
```

- The Supervisor StorageClass annotation `cns.vmware.com/hostLocalPolicy: "true"` marks a
  host-local class. When `supports_host_local_storage` is enabled, the provisioner forwards it to CSI
  as the `hostLocalPolicy` parameter.
- The Supervisor provisioner runs with `--strict-topology`. A WFFC request therefore carries only
  the selected Node's `{zone, hostname}`.
- WCP CreateVolume takes the host-local branch only for a request that carries both zone and
  hostname keys.
  - `getHostMoRefsForHostLocalVolume` (`wcp/controller_helper.go`) converts the `kubernetes.io/hostname`
    values into host MoIDs through the dedicated-Node map (`GetNodeNameToHostMoIDMap`), and passes them
    to CNS as `CnsVolumeCreateSpec.Hosts`.
  - It returns `{zone, hostname}` for the host CNS selected.
  - An unknown Node fails with `Internal`.
- PVCSI discovers a worker's host from the `kubernetes.io/hostname` value in its boot PVC's
  accessible topology. When it creates a Supervisor PVC, it renames the guest key
  `topology.csi.vmware.com/host` to `kubernetes.io/hostname`.
- CnsRegisterVolume derives `{zone, hostname}` from the datastore's exclusive host by reversing the
  dedicated-Node map.

Every one of these paths stores or transports a Supervisor **Node name** as the identity of a
physical host. This behavior is unchanged when HostLocalStorage is enabled without PodVM v2.

## 3. Problem

### 3.1 Retired Node names in immutable PV affinity

The 9.2 vCenter/Supervisor upgrade enables the features before any ESXi host is upgraded. Host-local
PVs created during that interval would still name dedicated Nodes. When the host is later upgraded:

```text
 t0  PV-a created: affinity hostname=esx-node-21   (dedicated Node exists)
 t1  host-21 enters maintenance mode, esx-node-21 is deleted
 t2  host-21 joins VirtualNode virtual-node-domain-c52
 t3  Pod using PV-a: no Node satisfies hostname=esx-node-21  →  unschedulable forever
```

`PersistentVolume.spec.nodeAffinity` is immutable, so the PV cannot be repaired in place.

### 3.2 A VirtualNode is not a host

A VirtualNode's CSINode advertises zone only (zonal design, section 6.3). For a WFFC PVC, the selected Node therefore
identifies a cluster. CSI needs the specific host the scheduler committed the Pod to, and it needs
it **before** the PodVM is created, because the volume must exist first.

### 3.3 The guest cannot use Supervisor Node names

A guest worker's boot disk pins it to one physical host. If CSI published a Supervisor Node name as
that host's identity, the guest label value would change at the ESXi upgrade. For a VirtualNode it
would name a cluster rather than a host.

## 4. Identity and topology contract

### 4.1 Three identities

| Identity | Example | Used for |
|---|---|---|
| Guest Node / worker VM | `worker-a` | Guest scheduling, PVCSI attach target |
| Physical ESXi host | `host-21` | Host-local datastore accessibility |
| Supervisor Node | `virtual-node-domain-c52` or `esx-node-27` | Supervisor scheduling, CSI NodeId, ListVolumes |

The guest topology **key** is `topology.csi.vmware.com/host`; its **value** is the host MoID. Zone
is always published alongside it. Host MoIDs are scoped to one vCenter, which matches the current
single-vCenter Supervisor.

### 4.2 Durable metadata

| Field | Writer | Reader | Meaning |
|---|---|---|---|
| StorageClass annotation `cns.vmware.com/hostLocalPolicy` | Existing SC integration | Provisioner, restore/clone admission | Host-local class marker (unchanged) |
| Supervisor PVC `csi.vsphere.volume-requested-topology` | PVCSI; restore/clone admission | Provisioner | Paired zone/host alternatives; may carry `topology.csi.vmware.com/host` |
| CreateVolume parameter `cns.vmware.com/host-local-topology` | Provisioner | WCP CSI | Zone-filtered, de-duplicated paired alternatives for a host-local class (section 6.1) |
| VolumeContext / PV attribute `cns.vmware.com/esxi-host-moid` | WCP CSI; provisioner copies it; CnsRegisterVolume | Recovery, tooling | Actual backing host |
| Supervisor PVC annotation `cns.vmware.com/esxi-host-moid` | Provisioner; CnsRegisterVolume | PVCSI, guest boot discovery, restore/clone admission | Namespace-readable mirror of the backing host |
| Supervisor PVC `csi.vsphere.volume-accessible-topology` | Provisioner; CnsRegisterVolume | PVCSI | Zone only for host-local results |
| Supervisor PV annotation `cns.vmware.com/podvm-host-pinned` | Provisioner; CnsRegisterVolume | Scheduler; WCP CSI for a bound PVC | Host pin for every new host-local PV |
| `PodVMPlacement` (`private.iaas.vmware.com/v1alpha1`) | Scheduler extender | WCP CSI (read-only) | Committed host for one Pod, before PodVM creation (section 6.3) |

The PV pin, the PV attribute and the PVC mirror carry the same value, derived from the same
CreateVolume result. They are written only when HostLocalStorage and PodVM v2 are both enabled.
Shared volumes never receive any of them, and neither do host-local volumes created with
HostLocalStorage alone.

### 4.3 Supervisor PV contract

```yaml
apiVersion: v1
kind: PersistentVolume
metadata:
  annotations:
    cns.vmware.com/podvm-host-pinned: host-21     # with HostLocalStorage + PodVM v2
spec:
  csi:
    volumeAttributes:
      cns.vmware.com/esxi-host-moid: host-21
  nodeAffinity:
    required:
      nodeSelectorTerms:
      - matchExpressions:
        - key: topology.kubernetes.io/zone        # zone only; no hostname
          operator: In
          values: [zone-1]
```

The scheduler must enforce the pin on every Node model. Before VirtualNodes exist, it allows only
the dedicated Node that represents `host-21`. Afterwards, it selects the VirtualNode that owns
`host-21` and constrains DRS to that host. Zone-only affinity cannot enforce this by itself.

## 5. Feature gating

The behavior in this document applies only when **both** features are enabled.

| Feature | Supervisor CSI / syncer | PVCSI | Provisioner |
|---|---|---|---|
| HostLocalStorage | Capability `supports_host_local_storage` | FSS `host-local-storage-support` | Capability read at startup |
| PodVM v2 | Capability `supports_podvm_v2`, latched as `IsPodVMV2EnabledAtStartup` (zonal design, section 5) | FSS `podvm-v2-support` | Capability read at startup (zonal design, section 5) |

| HostLocalStorage | PodVM v2 | Guest host-local topology | Supervisor host-local PV |
|---|---|---|---|
| Disabled | Any | Host-local not available | Host-local not available |
| Enabled | Disabled | **Unchanged:** zone + Supervisor Node name (hostname) | **Unchanged:** zone + `kubernetes.io/hostname` affinity |
| Enabled | Enabled, no VirtualNode yet | Zone + host MoID | Zone only + pin; scheduler pins to the dedicated Node |
| Enabled | Enabled, VirtualNodes exist | Zone + host MoID | Zone only + pin; scheduler selects the owning VirtualNode and constrains DRS |

**Supervisor check.** WCP CSI uses `isHostLocalStorageAndPodVMV2Enabled`
(`wcp/host_local_topology.go`): `isHostLocalStorageSupportEnabled && IsPodVMV2EnabledAtStartup`. The
syncer and admission handler use `commonco.IsHostLocalStorageAndPodVMV2Enabled`
(`commonco/hostlocal_podvmv2.go`). PodVM v2 uses the latched startup value, so one process never mixes
the two behaviors. If either capability is off at startup, a late-enablement watcher restarts the
container when it turns on.

**Other prerequisites on the Supervisor:**

- **TKGsHA.** A host-local PodVM v2 request fails with `FailedPrecondition` when `tkgs-ha` is off:
  "host-local volume provisioning with supports_podvm_v2 requires the tkgs-ha feature".
  Candidates are resolved per zone, and the result is zone-only topology; both need the
  topology-aware Supervisor.
- **Multiple clusters per zone and PodVM on a stretched Supervisor.** Candidate hosts reach CNS as
  `CnsVolumeCreateSpec.Hosts` only on the multiple-clusters-per-zone create path
  (`common/vsphereutil.go`). The namespace's active clusters come from the zone informer that the
  same feature starts. These capabilities shipped before `supports_podvm_v2`, so a Supervisor with
  PodVM v2 always has them. No separate gate is added.
- **API discovery.** `PodVMPlacement` is not a startup requirement (`pkg/apigate`). WCP CSI reads it
  only on the VirtualNode WFFC path. The Supervisor role grants only `get` on `podvmplacements`
  (`manifests/supervisorcluster/1.34`–`1.36/cns-csi.yaml`), so read-only use is enforced by
  authorization.

**HostLocalStorage alone in WCP CSI:**

- A request carrying `cns.vmware.com/host-local-topology` is rejected with `InvalidArgument`.
- A host-local request with `supports_host_local_storage` off fails with `Unimplemented`.

**PVCSI check.** `commonco.IsHostLocalStorageAndPodVMV2EnabledInGuest` requires all four switches:

- the `host-local-storage-support` and `podvm-v2-support` PVCSI FSSs;
- the `supports_host_local_storage` and `supports_podvm_v2` Supervisor capabilities.

Each PVCSI FSS is paired with its capability through `WCPFeatureStateAssociatedWithPVCSI`. When the
check is false, PVCSI keeps its existing HostLocalStorage behavior, gated by
`IsPVCSIFSSEnabled(host-local-storage-support)` as before. On late enablement,
`HostLocalStorageAndPodVMV2CapabilitiesToWatchInGuest` watches the capabilities that are still
disabled, but only when both PVCSI FSSs are on. The guest controller and the syncer restart when a
watched capability turns on.

**Provisioner.** It reads both capabilities once at startup and uses `hostLocalPodVMV2Enabled()`. Its
restart watcher polls every two minutes, and exits the process when any of these capabilities that
was off at startup turns on:

- `Workload_Domain_Isolation_Supported`
- `supports_podvm_v2`
- `supports_host_local_storage`

**Release requirement: guest FSS alignment.** VKR ships with both PVCSI FSSs,
`host-local-storage-support` and `podvm-v2-support`, enabled, so the effective guest state follows
the Supervisor capabilities. The defaults in the 1.36 and 1.37 guest manifests in this repository
stay `"false"`; the VKR release configuration turns them on.

A guest is unsupported if its Supervisor runs both features while `podvm-v2-support` is off. Its
worker gets no host label, because the boot PVC is zone-only. The response path still writes
`host=<MoID>` guest PV affinity from the mirror, so guest host-local pods would not schedule.

**Committed volumes are read by data.** The PVCSI response and full-sync backfill paths choose by
what the Supervisor PVC carries, not by the current switches. A PVC with the
`cns.vmware.com/esxi-host-moid` mirror yields the host MoID; any other PVC keeps the existing
hostname-to-host-key rename.

## 6. Design changes

Each subsection below describes the behavior with **HostLocalStorage + PodVM v2**. With
HostLocalStorage alone, each path keeps the behavior described in section 2.

### 6.1 Request transport (external-provisioner)

`prepareProvision` (`pkg/controller/controller.go`) takes the physical-host path when all of the
following hold:

- TKGsHA is enabled;
- the PVC carries `csi.vsphere.volume-requested-topology`;
- both features are enabled;
- the class is not vDPP.

Shared non-vDPP classes take this path too, and their host keys are stripped. Every other case uses
the existing `GenerateAccessibilityRequirementsFromPVCAnnotation`.

`preparePhysicalHostTopology` (`pkg/controller/host_local_topology.go`):

1. **Validates every segment.** It rejects:
   - an empty segment;
   - a segment that carries both `topology.csi.vmware.com/host` and `kubernetes.io/hostname`;
   - an empty host value;
   - a host or hostname without a zone.
2. **Drops segments outside the namespace's zones** when Workload Domain Isolation is enabled.
3. **Builds the normal CSI `AccessibilityRequirements`** from the remaining segments with the host keys
   removed and duplicates dropped. Requisite and preferred are the same list. So a key that no
   CSINode advertises never reaches Supervisor PV affinity.
4. **Forwards the paired alternatives** as `cns.vmware.com/host-local-topology` when the class is host-local and at
   least one segment carries a host or hostname. The value is the zone-filtered, de-duplicated list.
   Zone-only alternatives stay in it, so their OR semantics survive.
5. **Sends zone topology only** for a shared class.

Validation failures surface in the provisioner as `ProvisioningNoChange` events, not as CSI errors.

```yaml
# Supervisor PVC written by PVCSI for guest Immediate with one host-local and one shared worker.
csi.vsphere.volume-requested-topology: >-
  [{"topology.kubernetes.io/zone":"zone-1","topology.csi.vmware.com/host":"host-21"},
   {"topology.kubernetes.io/zone":"zone-1"}]
```

Each object is a conjunction; objects are alternatives. The alternatives are never flattened into
independent host and zone lists, which would admit a cross-product the guest never requested.

**Direct PodVM requests (no annotation).**

- **WFFC:** with `--strict-topology`, requisite and preferred are the selected Node's own CSINode
  term: `{zone, hostname}` for a dedicated Node, `{zone}` for a VirtualNode.
- **Immediate (and WFFC without strict topology):** `aggregateHostLocalNodeTopologies` builds one
  term per CSINode from **that CSINode's own keys**. During a rolling upgrade, dedicated Nodes
  advertise `[zone, hostname]` and VirtualNodes advertise `[zone]`, so one Node's keys cannot describe
  them all.
  - It skips deleting or keyless CSINodes, missing or deleting Nodes, Nodes without the advertised
    labels, and terms without a zone.
  - With Workload Domain Isolation, it also skips zones outside the namespace.
  - The terms are sorted and de-duplicated.

vDPP classes keep their existing annotation path unchanged.

**Parameter ownership.**

- `cns.vmware.com/host-local-topology` is owned by the provisioner. With both features enabled, a
  value supplied through StorageClass parameters is removed before the provisioner sets its own.
- For a host-local class, PVC identity is forwarded with the `extra-create-metadata` keys even when
  `--extra-create-metadata` is off, because the placement step (section 6.3) needs it to find the consuming Pod. The keys are
  `csi.storage.k8s.io/pvc/name`, `pvc/namespace`, `pv/name`, `sc/name` and
  `csi.vsphere.k8s.io/linked-clone`.
- `hostLocalPolicy=true` is sent whenever HostLocalStorage is on and the class carries the
  annotation.

### 6.2 Candidate host resolution (WCP CSI)

Every host-local request with both features takes the host-local branch, including a zone-only
request.

| Features | Resolution |
|---|---|
| HostLocalStorage only | Existing path: requested `kubernetes.io/hostname` values through `GetNodeNameToHostMoIDMap`, taken only for a zone + hostname request |
| HostLocalStorage + PodVM v2 | `hostLocalInventory` + `hostLocalCandidates` (`wcp/host_local_topology.go`) |

**Parsing.** `parseHostLocalTopology` requires a JSON list with at least one segment. Each segment
must have a zone, at most one of `topology.csi.vmware.com/host` and `kubernetes.io/hostname`, no
empty value, and no other key. Failures are `InvalidArgument`. Without the parameter, the normal
preferred segments (or requisite, if preferred is empty) are validated the same way.

**`hostLocalInventory`** builds `host MoID → {zone, owning Node}`:

1. **Check the request.** No zone in the request, or no PVC namespace, is `InvalidArgument`.
2. **Resolve ownership.** Read the current owners from `GetNodeIDtoNameMap`. With PodVM v2 that is
   the host-ownership inventory from the zonal design (section 6.1): dedicated Nodes from `vmware-system-esxi-node-moid`, and VirtualNodes from their
   validated, Ready `NodeMapping`. An error fails the attempt with `Unavailable`, because an
   incomplete view must not be read as "this host has no owner".
3. **Find the clusters.** For each requested zone, take the namespace's **active** clusters in that
   zone (`GetActiveClustersForNamespaceInRequestedZones`, from the namespace's Zone CR). A zone with no
   active cluster is skipped; any other error is `Internal`.
4. **Collect owned hosts.** Read each cluster's hosts from vCenter (`GetHostsByCluster`). Keep a host
   only if it has a current owner; an unowned host is logged and excluded. A host found in two
   zones is `Internal`.

**`hostLocalCandidates`** intersects each requested alternative with that inventory and with a
normal CSI requirement segment:

- the zone must match exactly;
- `topology.csi.vmware.com/host` selects exactly that host MoID;
- `kubernetes.io/hostname` selects the hosts owned by that Node, compared case-insensitively;
- a zone-only alternative selects every owned host in the zone.

A host-constrained segment is never widened. If no host remains, the request fails with
`FailedPrecondition`.

**Snapshot restore.** When the source volume's datastore is exclusive to one host,
`narrowToSnapshotSourceHost` narrows the candidates to that host. If the host is not a candidate, the
request fails with `InvalidArgument`.

**Linked clones.** The source datastore is passed to CNS as `datastores`, and CNS receives no host
list. `getHostExclusiveDatastoreHost` records the source host only when exactly one host mounts the
datastore. With more mounts, the request is not narrowed. With zero mounts, or a failed mount read,
it fails with `Internal`. HostLocalStorage alone keeps the existing behavior: the request carries the
source host's single hostname, inherited from the source PVC.

### 6.3 Direct PodVM WFFC placement (WCP CSI)

For every host-local request with both features, `constrainToPodPlacement` (`wcp/pod_placement.go`)
constrains the candidates by binding context. The context comes from the PVC and its StorageClass,
not from the candidate count:

| Path | Reads `PodVMPlacement` | Host source |
|---|---|---|
| PVC already bound (reuse, Retain) | No | The bound PV's `cns.vmware.com/podvm-host-pinned`. A PV without it fails: CSI refuses to guess. |
| Immediate StorageClass (including every guest backing class) | No | CNS selects among the candidates |
| WFFC, selected Node is a dedicated ESXi Node | No | The single host that Node owns in the inventory |
| WFFC, selected Node is a VirtualNode | **Yes** | `spec.target.hostMoID` |
| Shared/zonal class | Not reached | Not host-pinned |

The inventory from section 6.2 is resolved for every host-local request before this step, so
Immediate and bound requests also list Nodes and NodeMappings.

The selected Node comes from `volume.kubernetes.io/selected-node`, read with a GET:

- A missing annotation is `Unavailable`, so the provisioner retries.
- A missing or deleting Node is `ResourceExhausted`, so the provisioner asks the scheduler to
  reschedule.
- The Node is classified by its `virtual-kubelet.io/provider` label. `wcp-virtual-node` is a
  VirtualNode, an absent label is a dedicated ESXi Node, and any other value fails the attempt.

**PodVMPlacement contract.** The platform's `PodVMPlacement` CRD
(`private.iaas.vmware.com/v1alpha1`, in the Supervisor controller-managers APIs at
`apis/private/podvm/v1alpha1`) records one scheduling decision per Pod.

- **Writer.** The Supervisor scheduler extender creates it from its Filter step, after DRS placement
  and before it returns the chosen VirtualNode. Filter runs before native VolumeBinding PreBind sets
  the PVC's selected Node, so the object exists when WFFC CreateVolume runs.
- **CSI mirror.** `pkg/internalapis/podvmv2/placement.go` mirrors only the fields CSI reads:
  `spec.nodeName`, `spec.target` and `spec.requiredFeatures`.

```yaml
apiVersion: private.iaas.vmware.com/v1alpha1
kind: PodVMPlacement
metadata:
  name: app-0                 # same name and namespace as the Pod
  namespace: tenant-a
  ownerReferences:            # controller reference to the Pod; its UID identifies the Pod incarnation
  - {apiVersion: v1, kind: Pod, name: app-0, uid: 6f1c..., controller: true}
spec:                         # written by the scheduler; CSI only reads it
  nodeName: virtual-node-domain-c52
  target:
    vCenterInstanceUUID: 42305b1e-8f1a-4a3b-9c2d-1234567890ab   # ServiceContent.about.instanceUuid
    clusterMoID: domain-c52                                      # must match the VirtualNode's cluster label
    hostMoID: host-21                                            # not updated when DRS migrates the PodVM
  storage: {storagePolicyID: ...}      # PodVM home and ephemeral disk; not read by CSI
  configSpec: {...}                    # VM creation spec for the virtual node; not read by CSI
  requiredFeatures:                    # features beyond v1alpha1
  - {name: MultipleNetworkInterfaces, consumers: [VirtualNode]}
status: {...}                 # written by the virtual node; reports the current host; never read
```

**Validation for host-local WFFC on a VirtualNode.** The following steps run in order. A failure
fails the attempt, and nothing widens the candidate set. Unless a step says otherwise, the failure is
`FailedPrecondition`.

1. **Cluster label.** The VirtualNode must carry `virtualnode.vmware.com/cluster-moid`.
2. **Consumer Pod.** Find the Pods that mount the PVC, from a Pod informer cache. The cache is started
   only with both features, and it strips `managedFields`.
   - Pods that are deleting, Succeeded or Failed are ignored.
   - A generic ephemeral volume counts only when its PVC is controlled by that Pod.
   - No consumer is `Unavailable`.
   - Consumers bound to other Nodes are ignored. Two consumers bound to the selected Node, or
     consumers bound only elsewhere, fail the attempt.
   - A single pending Pod is the consumer. With several pending Pods, the consumer is the one whose
     placement names the selected Node. More than one match fails the attempt; no match is
     `Unavailable`.
3. **Read the placement.** GET the placement with the Pod's name in the Pod's namespace. If it is
   missing or deleting, or its controller owner reference is not `v1/Pod` with that Pod's name and
   UID, the result is `Unavailable` ("not written yet"). Pod names are reused and garbage collection
   is asynchronous, so a placement left by an earlier Pod with the same name is treated as not
   written yet.
4. **Required features.** No `spec.requiredFeatures` entry may list `CSI` as a consumer. CSI supports
   no feature beyond v1alpha1, so such an entry means the object carries data CSI cannot see. Features
   for other consumers, for example `MultipleNetworkInterfaces` for the virtual node, do not block
   CSI.
5. **Node.** `spec.nodeName` must equal the selected Node.
6. **vCenter.** `spec.target.vCenterInstanceUUID` must equal the configured vCenter's instance UUID,
   case-insensitively; an empty value is rejected. NodeMapping publishes bare MoIDs with no vCenter
   identity, so this is the only per-placement guard that `hostMoID` belongs to the vCenter CSI
   resolves against.
7. **Cluster.** `spec.target.clusterMoID` must equal the VirtualNode's `virtualnode.vmware.com/cluster-moid`
   label (#4499). A VirtualNode fronts one cluster, so a placement for another cluster is stale or
   meant for another Node.
8. **Host ownership.** `spec.target.hostMoID` must be non-empty and **owned by the selected
   VirtualNode** in the inventory. That holds only when the VirtualNode's validated, Ready
   NodeMapping lists the host and no other Node contests it.
9. **Candidate.** The host must still be in the candidate set from section 6.2, after the zone,
   namespace and snapshot-source restrictions.

`hostMoID` is the scheduler's decision. The scheduler rewrites it when placement is retried before
the PodVM exists. A DRS migration does not change it; the placement's status reports the current
host. CSI reads it only while provisioning, before the PodVM exists. Keeping a PodVM with a
host-local volume on its host afterwards is up to the platform.

### 6.4 Result contract (WCP CSI)

With HostLocalStorage alone, the result is unchanged. `resolveHostLocalAccessibleTopologySegments`
returns `{zone, kubernetes.io/hostname}` for the host CNS selected, and no backing host is added to
`VolumeContext`.

For every host-local result with HostLocalStorage + PodVM v2, `hostLocalVolumeResult` returns:

- `AccessibleTopology = [{topology.kubernetes.io/zone: <zone>}]`, with no hostname;
- `VolumeContext["cns.vmware.com/esxi-host-moid"] = <actual backing host>`.

The host must be one of the candidates and have a known zone. If topology cannot be built, the
volume and its operation record are deleted, and the call returns `Internal`.

If CNS returns no host, `recoverHostLocalVolumeHost` reads the new volume's datastore and takes its
single host mount. A linked clone, for example, has no CNS placement host. If the datastore has zero
or several mounts, the call returns `Internal` and keeps the volume and operation record for the
retry. Recovery also runs for HostLocalStorage-only requests that are not linked clones.

### 6.5 PVC mirror and initial PV pin (external-provisioner)

`hostLocalResultHost` (`pkg/controller/host_local_result.go`) validates the response **before** it
is cached or published. It applies only to a host-local class with both features enabled:

- The response must carry a non-empty `cns.vmware.com/esxi-host-moid` with no surrounding whitespace.
  It must also have exactly one topology segment that holds only a non-empty zone. A hostname segment
  is rejected rather than baked into an immutable PV.
- A failure returns `ProvisioningInBackground` before the result is cached, so the next attempt
  calls CreateVolume again.
- Shared and vDPP classes are never checked or pinned.
- With HostLocalStorage alone, nothing is checked. The PV copies WCP's zone + hostname affinity, no
  pin or mirror is written, and the accessible topology is published by the existing path.

After validation, the provisioner:

- **Writes the PVC metadata first.** The host mirror and the zone-only
  `csi.vsphere.volume-accessible-topology` go in **one** PVC update, before the PV is created. The
  update is a GET and Update inside a retry-on-conflict loop, guarded by the resourceVersion of the
  GET. It is skipped when both values are already set.
- **Pins the initial PV.** It sets `cns.vmware.com/podvm-host-pinned` on the PV object it returns, so
  the provisioner library writes the pin in the **initial** PV Create rather than in a later patch.

The existing generic code still copies `VolumeContext` into PV attributes. The pin and the PV
survive deletion of a PVC with the Retain policy.

### 6.6 PVCSI provisioning and affinity backfill

- **Request:**
  - A host key with `host-local-storage-support` off fails with `Unimplemented`, as before.
  - With `IsHostLocalStorageAndPodVMV2EnabledInGuest`, guest `topology.csi.vmware.com/host` segments
    are forwarded unchanged in the Supervisor PVC annotation.
  - Otherwise the existing host-to-hostname rename is kept.
- **Response:** a Supervisor PVC with the host mirror goes through `GuestAccessibleTopology`
  (`pkg/csi/service/common/guest_topology.go`), which builds
  `{zone, topology.csi.vmware.com/host: <host MoID>}` from PVC annotations. Any other PVC keeps the existing hostname-to-host-key rename. A
  shared result stays zone-only.
- **Backfill:** `AddNodeAffinityRulesOnPV` in PVCSI full sync makes the same data-driven choice.

PVCSI never reads the Supervisor StorageClass. The target policy is interpreted on the Supervisor,
which returns zone-only results for shared classes even when the request carried host keys.

### 6.7 Guest worker boot topology

The CSINodeTopology reconciler (`csinodetopology_controller.go`) runs only with the TKGsHA FSS
enabled. It reads the worker's non-removable boot PVC:

| Boot PVC state | Published worker topology |
|---|---|
| Bound, zone-only result, no host mirror (shared boot disk) | `zone` |
| Bound, host mirror present | `zone` + `topology.csi.vmware.com/host: <mirror>` |
| Pending, malformed or missing accessible topology, hostname segment without a mirror, or zone mismatch with the VM | Retry; publish nothing |

This table applies with HostLocalStorage + PodVM v2 (`getHostMoIDFromNonRemovableVolume`), latched at
syncer startup. With HostLocalStorage alone, the reconciler keeps the existing behavior
(`getHostnameFromNonRemovableVolume`). The worker's host label is then the `kubernetes.io/hostname`
value from the boot PVC's accessible topology, and only a Pending boot PVC is retried. With both
features, a hostname value is never renamed into a MoID.

PVCSI `NodeGetInfo` is unchanged in both modes: it returns the labels this reconciler writes.

### 6.8 CnsRegisterVolume

A registration is host-local when `supports_host_local_storage` is enabled and the volume's policy is
a host-local policy. With HostLocalStorage alone, registration is unchanged:
`getHostLocalAccessibleTopology` returns `{zone, kubernetes.io/hostname}` by reversing the
dedicated-Node map, and no pin or mirror is written.

With HostLocalStorage + PodVM v2, `getHostLocalAccessibleTopology` reads the datastore's single host
mount from vCenter, and the zone from that host's parent cluster. No Node lookup is made, so
registration works with no matching Supervisor Node: before the upgrade, during it, or on a
VirtualNode. A missing or ambiguous datastore mount, or an unmapped zone, fails registration with
`ReasonTopologyUnresolved`.

For a host-local registration:

- **New PV, or volume-mode replacement PV.** It is created with zone-only affinity, the pin and the
  host attribute (`setHostLocalPVMetadata`).
- **New PVC.** It is created with the mirror and zone-only accessible topology.
- **Reused PVC.**
  - If its mirror names a different host, registration is rejected.
  - If it has no topology, one merge patch adds the topology and the mirror.
  - If it already has compatible topology, a separate patch adds only the mirror.
- **Reused PV whose VolumeHandle matches the volume.** `ensureHostLocalPinOnPV` adds a missing pin. A
  pin that names another host is an error, and the request is requeued. If the PV's required
  affinity still contains `kubernetes.io/hostname`, a `HostLocalPVHostnameAffinity` warning event
  explains that the immutable affinity can only match a Node with that label.

Immutable affinity and volume sources are never rewritten. Shared registrations remain unpinned.

### 6.9 Restore and clone admission mutation

The syncer's CNS-CSI admission handler (`mutateNewPVC`) copies a source PVC's topology into a new PVC
whose data source is a VolumeSnapshot in the same namespace. The source host comes from the source
PVC's `cns.vmware.com/esxi-host-moid` mirror (`sourceBackingHost`, `admissionhandler/mutatepvctopology.go`),
and only with HostLocalStorage + PodVM v2. Without both features, or for a source without the mirror,
the existing zone-only narrowing (`zonesToTopologyAnnotation`) is kept.

The target is **host-local** when either of these holds:

- it is a linked clone (`csi.vsphere.volume/fast-provisioning: "true"`, with the linked-clone feature
  enabled);
- its StorageClass carries `cns.vmware.com/hostLocalPolicy: "true"`.

A PVC with no StorageClass, or a StorageClass that is not found, counts as shared. Any other API error
fails admission with an error.

`restoreRequestedTopology` and `permittedSegment` rewrite only `csi.vsphere.volume-requested-topology`:

- **Host-local target:**
  - Zone-only segments become `{zone, topology.csi.vmware.com/host: <source host>}`.
  - Host segments survive only if they name the source host.
  - A direct `kubernetes.io/hostname` constraint is kept, for WCP to intersect with the source host.
  - Zones outside the source are dropped, and duplicates are removed.
- **Shared target:** segments are filtered to the source's zones; no host key is added. A shared
  target never inherits a pin.
- **Denied:** the request is denied when the annotation cannot be parsed, when a host-local source has
  no zone, or when no segment survives.

### 6.10 Unchanged paths

| Path | Why no change |
|---|---|
| ControllerPublishVolume | Attaches by the PodVM's VM UUID from the Pod found through PVC and `spec.nodeName`. A VirtualNode name works there. |
| ControllerUnpublishVolume | Detaches by the VM UUID saved on the VolumeAttachment (`CSI_Detach_Supported`), as described in the zonal design. |
| ListVolumes | Uses the host-ownership map from the zonal design for both shared and host-local volumes. |
| Delete, expand, generic snapshot | Address the CNS volume ID only. |
| NodeGetInfo (guest) | Passes the CSINodeTopology labels through; only the reconciler's input changed. |
| Existing hostname-affinity PVs | Not rewritten. They need a separate supported remediation before their Nodes retire. |
| Host-local paths with HostLocalStorage alone | Every path in section 6 keeps its existing behavior until PodVM v2 is also enabled. |

## 7. End-to-end workflows

### 7.1 Direct PodVM, host-local WFFC on a VirtualNode

```mermaid
sequenceDiagram
    participant S as Scheduler and extender
    participant P as external-provisioner
    participant C as WCP CSI
    participant K as Kubernetes API
    participant N as Virtual node
    participant V as vCenter/CNS
    S->>K: Extender Filter creates PodVMPlacement named after the Pod (nodeName, target.hostMoID=host-21)
    S->>K: VolumeBinding PreBind sets PVC selected-node = virtual-node-domain-c52
    P->>C: CreateVolume(hostLocalPolicy, zone topology, PVC identity)
    C->>K: list Nodes and NodeMappings (ownership)
    C->>V: cluster hosts for zone-1 (namespace-active clusters)
    C->>K: GET PVC, StorageClass and selected Node
    C->>K: find consumer Pod (informer), GET PodVMPlacement
    C->>C: validate owner UID, features, Node, vCenter, cluster and host ownership, narrow to host-21
    C->>V: CNS CreateVolume(Hosts=[host-21])
    V-->>C: volume on host-21
    C-->>P: AccessibleTopology=[zone-1], esxi-host-moid=host-21
    P->>K: PVC update: accessible-topology and esxi-host-moid (one write)
    P->>K: PV Create: zone-1 affinity and podvm-host-pinned=host-21
    S->>K: bind Pod to virtual-node-domain-c52
    N->>V: create PodVM on host-21 from spec.configSpec
    C->>V: ControllerPublishVolume attaches the volume by PodVM UUID
```

### 7.2 Direct PodVM, host-local WFFC on a dedicated ESXi Node

Same as 7.1, but without the Pod and `PodVMPlacement` reads. The selected Node owns exactly one host,
which is intersected with the candidates. This also applies when PodVM v2 is enabled before any ESXi
upgrade.

### 7.3 Direct PodVM, host-local Immediate

No consumer exists. The provisioner aggregates per-CSINode topology. WCP resolves every owned host in
the requested zones, and CNS selects one. The result and PV contract are the same as in 7.1. The
scheduler then places the first consumer Pod by the pin.

### 7.4 VKS guest PVC, WFFC or Immediate

1. The guest worker's CSINode advertises `{zone, topology.csi.vmware.com/host}` from its boot PVC
   (section 6.7), or zone only for a shared boot disk.
2. PVCSI creates the Supervisor PVC with the requested topology: the selected worker's segment for
   WFFC, or the segments of all eligible workers for Immediate. Host keys are forwarded unchanged. The
   backing Supervisor class is Immediate, so no `PodVMPlacement` is involved.
3. The provisioner forwards `cns.vmware.com/host-local-topology`. WCP restricts candidates to the
   named hosts, and CNS selects one.
4. The Supervisor PV gets zone-only affinity and the pin. The Supervisor PVC gets the mirror.
5. PVCSI returns guest `AccessibleTopology = {zone-1, topology.csi.vmware.com/host: host-21}`, and the
   guest PV's affinity names the physical host.

The guest result is identical whether a dedicated Node or a VirtualNode represents `host-21`.

## 8. Upgrade behavior

```text
 vCenter/Supervisor 9.2 upgrade      ESXi host-21 upgrade             ESXi host-24 upgrade
 (HostLocalStorage + PodVM v2 on)    (dedicated Node → VirtualNode)
 ───────────────┬─────────────────────────────┬──────────────────────────────┬──────────────▶
                │ new local PV-a:              │ PV-a unchanged:               │
                │  zone-1 + pin host-21        │  scheduler now selects the    │
                │  scheduler → esx-node-21     │  VirtualNode owning host-21,  │
                │                              │  DRS constrained to host-21   │
```

- **No affinity migration.** PV affinity is zone-only from first creation, so the transition changes
  only the host-to-Node mapping, which comes from NodeMapping (zonal design, section 6.1).
- **Mixed interval.** Candidate resolution, the dedicated-Node WFFC path and per-CSINode aggregation
  all handle dedicated Nodes and VirtualNodes in the same request.
- **Hand-off gap.** A host with no owner is not a candidate, for example between the deletion of its
  dedicated Node and its appearance in the NodeMapping. Provisioning on that host retries; it never
  falls back to an unconstrained placement.
- **Pre-existing hostname-affinity PVs** created before this contract are out of scope (section
  6.10). This includes volumes created while HostLocalStorage was enabled without PodVM v2.
  - If PodVM v2 is enabled later on such a cluster, guest worker host labels change from hostname to
    host MoID. Existing guest PVs with `host=<hostname>` affinity, and Supervisor PVs with hostname
    affinity, then stop matching.
  - CnsRegisterVolume reports such a reused PV with the `HostLocalPVHostnameAffinity` warning
    (section 6.8).
  - A remediation is required if HostLocalStorage ships before PodVM v2.

### 8.1 Example: a cluster partway through the ESXi upgrade

A Supervisor partway through the ESXi upgrade, with HostLocalStorage and PodVM v2 both enabled, and a
host-local StorageClass. The namespace is assigned zone-1 and zone-2.

| ESXi host | Zone / cluster | State | Supervisor representation | Owner in WCP inventory |
|---|---|---|---|---|
| host-11 | zone-1 / `domain-c8` | Not upgraded | Dedicated Node `esx-11` | `esx-11` |
| host-12 | zone-1 / `domain-c8` | Not upgraded | Dedicated Node `esx-12` | `esx-12` |
| host-13 | zone-1 / `domain-c8` | Upgraded to 9.2 | VirtualNode `vn-c8` | `vn-c8` |
| host-14 | zone-1 / `domain-c8` | Upgraded to 9.2 | VirtualNode `vn-c8` | `vn-c8` |
| host-15 | zone-1 / `domain-c8` | Mid-upgrade: dedicated Node deleted, not yet in the NodeMapping | None | **None, so never a candidate** |
| host-21, host-22 | zone-2 / `domain-c9` | Upgraded to 9.2 | VirtualNode `vn-c9` | `vn-c9` |

```yaml
# Dedicated Nodes, unchanged
Node esx-11:    labels {topology.kubernetes.io/zone: zone-1, kubernetes.io/hostname: esx-11}
CSINode esx-11: topologyKeys [topology.kubernetes.io/zone, kubernetes.io/hostname]
# VirtualNodes: zone only, no hostname key
Node vn-c8:     labels {topology.kubernetes.io/zone: zone-1, virtualnode.vmware.com/cluster-moid: domain-c8}
CSINode vn-c8:  topologyKeys [topology.kubernetes.io/zone]
# Ownership (NodeMapping)
NodeMapping vn-c8: status.hosts [host-13, host-14], Ready=True
NodeMapping vn-c9: status.hosts [host-21, host-22], Ready=True
```

If a NodeMapping also lists a host that a dedicated Node holds, the dedicated Node keeps ownership,
and the conflict is logged.

**1. Direct PodVM, Immediate.** The provisioner aggregates each CSINode's own keys, then sorts the
terms and removes duplicates:

```yaml
requisite:
  - {kubernetes.io/hostname: esx-11, topology.kubernetes.io/zone: zone-1}
  - {kubernetes.io/hostname: esx-12, topology.kubernetes.io/zone: zone-1}
  - {topology.kubernetes.io/zone: zone-1}     # vn-c8
  - {topology.kubernetes.io/zone: zone-2}     # vn-c9
# no cns.vmware.com/host-local-topology; PVC name/namespace present
```

The WCP candidates are host-11, host-12, host-13, host-14, host-21 and host-22, but never host-15. A
hostname term resolves to that dedicated Node's host. A zone-only term selects every owned host in
the zone. If CNS selects host-13:

```yaml
# CreateVolume response
AccessibleTopology: [{topology.kubernetes.io/zone: zone-1}]
VolumeContext:      {cns.vmware.com/esxi-host-moid: host-13}
# Supervisor PVC (one update, before the PV is created)
cns.vmware.com/esxi-host-moid: host-13
csi.vsphere.volume-accessible-topology: '[{"topology.kubernetes.io/zone":"zone-1"}]'
# Supervisor PV (initial Create)
metadata.annotations:     {cns.vmware.com/podvm-host-pinned: host-13}
spec.nodeAffinity:        topology.kubernetes.io/zone In [zone-1]      # no hostname
spec.csi.volumeAttributes: {cns.vmware.com/esxi-host-moid: host-13}
```

**2. Direct PodVM, WFFC on the dedicated Node `esx-12`.** With strict topology,
`requisite = preferred = [{kubernetes.io/hostname: esx-12, topology.kubernetes.io/zone: zone-1}]`.
WCP narrows to esx-12's single host, host-12, without reading `PodVMPlacement`. Result: zone-1,
`esxi-host-moid: host-12`, pin `host-12`.

**3. Direct PodVM, WFFC on the VirtualNode `vn-c8`.**
`requisite = preferred = [{topology.kubernetes.io/zone: zone-1}]`, which matches host-11 to host-14.
WCP finds the consuming Pod from the PVC identity and reads its `PodVMPlacement`:
`spec: {nodeName: vn-c8, target: {hostMoID: host-14, clusterMoID: domain-c8, vCenterInstanceUUID: <configured vCenter>}}`.

- host-14 is accepted because vn-c8 owns it, the cluster matches and it is a candidate. Result: zone-1,
  `esxi-host-moid: host-14`, pin `host-14`.
- A placement naming host-11 (owned by esx-11), host-15 (no owner) or cluster `domain-c9` is rejected
  with `FailedPrecondition`, and provisioning retries on the same Node.

**4. VKS data volume, with workers on a dedicated host and an upgraded host.** Guest workers run on
host-12 and host-13. PVCSI forwards host MoIDs:

```yaml
# Supervisor PVC csi.vsphere.volume-requested-topology
[{"topology.kubernetes.io/zone":"zone-1","topology.csi.vmware.com/host":"host-12"},
 {"topology.kubernetes.io/zone":"zone-1","topology.csi.vmware.com/host":"host-13"}]
# CreateVolume to WCP
requisite/preferred: [{topology.kubernetes.io/zone: zone-1}]
cns.vmware.com/host-local-topology: <the two pairs above>
```

The candidates are exactly host-12 and host-13, whichever kind of Node owns each. If CNS selects
host-12, the Supervisor PV is zone-1 with pin `host-12`. The guest PV has affinity
`{zone-1, topology.csi.vmware.com/host: host-12}`, which matches the worker label read from its boot
PVC mirror.

**5. Later, host-12 is upgraded and joins `vn-c8`.** `esx-12` is deleted, and NodeMapping vn-c8
becomes `[host-12, host-13, host-14]`. No PV changes. The Supervisor PV's zone-1 affinity matches
vn-c8, and the scheduler keeps the PodVM on the pinned host-12. The guest PV's `host=host-12` is
unchanged, because the guest label does not depend on the Supervisor Node model.

**Contrast, HostLocalStorage only.** The same volume would have Supervisor PV affinity
`kubernetes.io/hostname In [esx-12]` and no pin. After `esx-12` is deleted, no Node matches, and the
PV cannot be scheduled again. Such volumes need remediation before PodVM v2 is enabled.

## 9. Failure handling

WCP CSI returns these gRPC codes. external-provisioner treats `Unavailable` as a retry and
`ResourceExhausted` as a reschedule request. It treats `FailedPrecondition`, `InvalidArgument` and
`Internal` as a finished attempt, which it retries later on the same selected Node.

| Condition | Code / behavior |
|---|---|
| Host-local request with `supports_host_local_storage` off | `Unimplemented` |
| `cns.vmware.com/host-local-topology` without both features, or malformed | `InvalidArgument` |
| Host-local PodVM v2 request with `tkgs-ha` off | `FailedPrecondition` |
| Ownership cannot be resolved (`GetNodeIDtoNameMap` error) | `Unavailable`. Candidates are never narrowed or widened from a partial view. |
| No requested zone, or no PVC namespace | `InvalidArgument` |
| Requested host has no owner, or is outside the zone or the namespace's active clusters | Not a candidate; `FailedPrecondition` if nothing remains |
| Snapshot source host not among the candidates | `InvalidArgument` |
| PVC has no selected Node yet | `Unavailable` |
| Selected Node missing or deleting | `ResourceExhausted` (reschedule) |
| Selected Node of an unsupported type, or a VirtualNode without its cluster label | `FailedPrecondition` |
| No consumer Pod yet | `Unavailable` |
| Ambiguous consumers | `FailedPrecondition` |
| `PodVMPlacement` missing, deleting or owned by another Pod UID | `Unavailable` (not written yet) |
| `spec.requiredFeatures` lists `CSI` as a consumer | `FailedPrecondition` until CSI supports the feature |
| Placement for another Node, vCenter or cluster | `FailedPrecondition` |
| Placement host not owned by the selected VirtualNode, or not a candidate | `FailedPrecondition`: the scheduler and NodeMapping disagree, the source constraints conflict, or the host cannot hold the volume |
| Bound PV has no pin, or its pinned host is not a candidate | `FailedPrecondition`; CSI does not guess a host |
| CNS result has no host and the datastore has zero or several mounts | `Internal`; the volume is kept for the retry |
| CNS result host not a candidate, or topology cannot be built | `Internal`; the volume is deleted |
| Provisioner: result without a host, or with a hostname segment | `ProvisioningInBackground` before caching; no PV is created; CreateVolume is retried |
| Provisioner: PVC metadata write fails | Retried with the same validated response |
| Guest boot PVC pending, incomplete or zone-inconsistent | Retry discovery; publish nothing |
| Registration datastore mounted by zero or several hosts, or zone unmapped | Fail registration (`ReasonTopologyUnresolved`) |

## 10. Implementation tasks

The request transport and the PV pin and PVC mirror are external-provisioner changes, on the Supervisor `vmware-6.3.0` branch.

| Area | Task | Repository / PR | Main code |
|---|---|---|---|
| Request transport | Transport paired physical-host alternatives as `cns.vmware.com/host-local-topology`; per-CSINode aggregation for host-local classes; forward PVC identity; restart on late capability enablement | Supervisor external-provisioner | `pkg/controller/host_local_topology.go`, `topology.go`, `controller.go`, `cmd/csi-provisioner/csi-provisioner.go` |
| Candidate hosts | Resolve host-local candidates from physical constraints, namespace-active clusters and current ownership | vSphere CSI Driver, #4457, #4475 | `wcp/host_local_topology.go`, `wcp/controller.go`, `wcp/controller_helper.go` |
| Placement | Read `PodVMPlacement` for host-local WFFC on a VirtualNode; dedicated-Node and bound-PV paths; Pod informer; read-only RBAC; cluster check | vSphere CSI Driver, #4457, #4475, #4481, #4499 | `wcp/pod_placement.go`, `internalapis/podvmv2/placement.go`, `kubernetes/informers.go`, Supervisor manifests |
| Result | Return the actual backing host and zone-only topology; recover the host from the datastore when CNS returns none | vSphere CSI Driver, #4457, #4475 | `wcp/host_local_topology.go`, `wcp/controller.go` |
| PV pin and PVC mirror | Validate host-local results before caching; one PVC update for the mirror and topology; pin on the initial PV | Supervisor external-provisioner | `pkg/controller/host_local_result.go`, `controller.go` |
| Guest provisioning | Forward guest host keys (new `podvm-v2-support` PVCSI FSS); build guest topology and backfill from the host mirror; restart on late enablement | vSphere CSI Driver, #4459 | `common/guest_topology.go`, `commonco/hostlocal_podvmv2.go`, `wcpguest/controller.go`, `wcpguest/controller_helper.go`, `syncer/pvcsi_fullsync.go`, `syncer/util.go` |
| Guest boot topology | Discover worker host topology from the boot PVC's host mirror | vSphere CSI Driver, #4459 | `cnsoperator/controller/csinodetopology/csinodetopology_controller.go` |
| CnsRegisterVolume | Registration: host and zone from vCenter, zone-only affinity, initial pin, mirror, pin on reused PVs, hostname-affinity warning | vSphere CSI Driver, #4442 | `cnsoperator/controller/cnsregistervolume/{util,cnsregistervolume_controller}.go` |
| Restore/clone admission | Preserve physical-host constraints in restore/clone admission mutation for host-local targets | vSphere CSI Driver, #4491 | `syncer/admissionhandler/{mutatepvctopology,cnscsi_admissionhandler}.go` |
