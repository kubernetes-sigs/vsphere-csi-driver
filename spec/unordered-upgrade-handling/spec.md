<!-- markdownlint-disable -->

# Handling CRD dependencies under unordered upgrades: CSI, SPQ, SPQ extensions

How the storage team's three operators (vSphere CSI, storage-policy-quota and
storage-policy-quota-extensions) should handle CRDs owned by other packages, now that Supervisor
2.0 upgrades packages in any order.

**Scope.** CRD issues only: a CRD or version that isn't served yet, a field that isn't in the
served schema, conversion. The following are out of scope:

- core Kubernetes APIs, including `storage.k8s.io`;
- `snapshot.storage.k8s.io` and related CRDs;
- the Capabilities CRD and CR.

These are treated as always present.

This follows the Supervisor guideline for unordered upgrades.

---

## 1. Decision: gate startup with an init container

### The problem

On Supervisor 2.n upgrades, packages upgrade in any order, and `dependsOn` doesn't order them.
When our operator starts, a CRD it needs from another package may be missing, or may not serve the
version we use yet. Today that causes one of these, depending on the code path:

- a crash loop: `os.Exit`, or a cache-sync timeout;
- a hang that never ends and that nothing restarts;
- a workflow that fails halfway and leaves partial state.

On greenfield 2.0 the bootstrapper installs packages in a fixed order, one at a time, and stops at
the first one that doesn't reconcile. That order is a constraint, not a safety net: a package
installed after CSI is never installed if CSI waits for it. mobility-operator and VKS are installed
after CSI, so CSI must not wait for their CRDs (3.3). Otherwise the risk starts with 2.n upgrades.

### The decision

Each component that needs another package's CRDs gets an **init container** that waits until those
CRD versions are served. The main containers start only after that.

### Why an init container

1. **CSI runs workflows, not plain reconciles.** Provisioning, attach and quota are sequences of
   steps. If a CRD needed by a later step is missing, starting the workflow is pointless, and
   failing halfway leaves partial state. Example: CSI finishes a volume operation, the quota-usage
   update fails, and quota drifts. Checking before anything starts avoids this.
2. **The old version keeps serving.** In a rolling update the new pod waits in `Init` and is not
   Ready, so the Deployment stops after replacing one pod. The remaining old replicas keep working
   until the dependency arrives.
3. **It's visible.** The pod shows `Init:0/1`. The gate logs, and sends an Event naming the missing
   CRD version and the workflow that needs it. kapp keeps the package in Reconciling, then fails at
   the progress deadline and retries.
4. **No misleading crash loops in CSI.** Kubelet runs no probes and starts no sidecars until init
   containers finish. A wait inside the driver process would instead get killed by the liveness
   probe every ~6.5 minutes (see 1.1), while the four CSI sidecars crash-loop.
5. **One place, enforced by code.** Every CRD version the pod uses from another package is in one
   list. Each entry is required, or required only while a named capability is activated (3.2).
   Controllers and informers don't check anything
   themselves. The exceptions are CRDs that exist only on some Supervisor types, and CRDs from
   packages that come up after CSI (4.2). A unit test fails if the code uses a CRD version the
   list doesn't declare.

### Why not the alternatives

| Alternative | Why not |
|---|---|
| **Degrade in the reconcile loop** (the guideline's default) | Suits controllers whose features are independent. CSI's workflows are sequential, so running part of one only produces failures and partial state further on. It also spreads checks across every controller, which is what we want to avoid |
| **Wait inside the container at startup** | Hides the problem: the container looks Running, and without a readiness probe also Ready. The Deployment then replaces every old replica with a waiting pod, so nothing serves. In CSI, the liveness probe also kills the driver every ~6.5 minutes and the sidecars crash-loop. Fixing that needs a startup probe, a readiness probe and code changes, which is more than one init container |
| **Do nothing** | Crash loops, permanent hangs and partial state, in random places |

### 1.1 Why a wait inside the CSI driver gets killed

- The driver creates its gRPC socket only after startup finishes (`pkg/csi/service/driver.go:197,231`).
- The liveness probe on `vsphere-csi-controller` (`/healthz` on port 9808; 30s initial delay, 180s
  period, 3 failures) is answered by the `liveness-probe` sidecar. That sidecar waits forever for
  the socket and opens port 9808 only after reaching the driver (livenessprobe
  `cmd/livenessprobe/main.go:129-175`).
- So while the driver waits, every probe gets "connection refused". After ~6.5 minutes (30s + 2 ×
  180s) kubelet kills the container, which starts the wait again with growing restart backoff. The
  pod's Event says "Liveness probe failed", which points at the wrong cause.

### How this fits the Supervisor guideline

The guideline prefers degrading in the reconcile loop, and allows an init container "when the main
container genuinely can't start without that precondition". We use it only for that case, and
follow its rules:

- check a contract (a served CRD version), never a peer's package version or image;
- bound each attempt and exit non-zero on timeout;
- least RBAC, same image as the main container;
- never gate a pod that serves webhooks;
- no wait cycles.

### Trade-offs we accept

- **One-node control plane:** there is no second replica, so the wait is an outage. That's no worse
  than today, and now it's visible.
- **The gate blocks the whole pod.** In CSI's controller pod, that includes both the driver and the
  syncer. A CRD that only one feature needs can hold back the whole rollout. Acceptable: the old
  pods keep serving, capabilities are on by default so those CRDs are expected anyway, and the goal
  is convergence.
- **The list must be kept up to date.** A unit test enforces it (section 3.4).

---

## 2. Dependency graph

Arrows point from our component to the package that ships the CRD.

- **Solid arrow:** watched or needed at startup today.
- **Dashed arrow:** used per request.
- In a solid arrow's label, items after **"per request"** behave like a dashed arrow.
- **Blue:** ours. **Yellow:** platform, always present.

### CSI

```mermaid
flowchart LR
  classDef ours fill:#dbeafe,stroke:#1d4ed8,stroke-width:2px
  classDef owner fill:#f3f4f6,stroke:#6b7280
  classDef platform fill:#fefce8,stroke:#a16207,stroke-dasharray:4

  CSI["vSphere CSI<br/>kubernetes-sigs/vsphere-csi-driver<br/>driver, syncer, webhook"]:::ours

  SPQ["storage-policy-quota<br/>Supervisor"]:::ours
  SAPI["supervisor-apis<br/>Supervisor, applied once at install"]:::owner
  VMOP["vm-operator<br/>vmware-tanzu/vm-operator"]:::owner
  SMS["external-snapshot-metadata<br/>in the CSI package today,<br/>planned as its own Addon"]:::owner
  VKS["CAPI / CAPV<br/>VKS"]:::owner
  DPO["Data protection operator"]:::owner
  NET["NSX / net-operator"]:::owner
  FVS["File Volume Service"]:::owner
  MOB["mobility-operator<br/>Supervisor"]:::owner

  subgraph PLAT["Platform, always present"]
    CAPS["Platform operator<br/>Capabilities"]:::platform
    CM["cert-manager<br/>Certificate"]:::platform
    SNAP["external-snapshotter<br/>VolumeSnapshot, Content, Class"]:::platform
  end

  CSI -->|"StorageQuotaPeriodicSync v1alpha1<br/>StoragePolicyQuota v1alpha2, v1alpha3<br/>per request: StoragePolicyUsage v1alpha3,<br/>StoragePolicyReservation v1alpha2"| SPQ
  CSI -->|"Zone v1alpha1, blocks startup<br/>AvailabilityZone v1alpha1"| SAPI
  CSI -->|"VirtualMachineSnapshot v1alpha5<br/>EncryptionClass v1alpha1<br/>per request: VirtualMachine v1alpha2, v1alpha5"| VMOP
  CSI -->|"SnapshotMetadataService v1beta1"| SMS
  CSI -.->|"Cluster v1beta2, VSphereCluster"| VKS
  CSI -.->|"CBTConfig v1alpha1, checked first"| DPO
  CSI -.->|"NetworkInfo, VPCNetworkConfiguration,<br/>NetworkInterface, VirtualNetwork"| NET
  CSI -.->|"FileVolume, FileVolumeService v1alpha1"| FVS
  CSI -.->|"mobility CRs v1alpha4"| MOB
  CSI --> CAPS
  CSI --> CM
  CSI -.-> SNAP
```

### storage-policy-quota and its extension

```mermaid
flowchart LR
  classDef ours fill:#dbeafe,stroke:#1d4ed8,stroke-width:2px
  classDef owner fill:#f3f4f6,stroke:#6b7280
  classDef platform fill:#fefce8,stroke:#a16207,stroke-dasharray:4

  EXT["storage-policy-quota-extensions<br/>Supervisor"]:::ours
  SPQ["storage-policy-quota<br/>Supervisor"]:::ours
  CSI["vSphere CSI<br/>kubernetes-sigs/vsphere-csi-driver"]:::ours
  VMOP["vm-operator<br/>vmware-tanzu/vm-operator"]:::owner
  VKS["CAPV<br/>VKS"]:::owner

  subgraph PLAT["Platform, always present"]
    CAPS["Platform operator<br/>Capabilities"]:::platform
    CM["cert-manager<br/>Certificate"]:::platform
    SNAP["external-snapshotter<br/>VolumeSnapshot"]:::platform
  end

  EXT -->|"CnsVolumeMetadata, waits and returns 503 until synced<br/>per request: CnsVolumeInfo v1alpha1"| CSI
  EXT -.->|"ClusterIssuer storage-quota-ca-issuer<br/>an object SPQ ships, not a CRD"| SPQ
  EXT -.->|"VirtualMachine, preferred version"| VMOP
  EXT -.->|"VSphereCluster, preferred version"| VKS
  EXT --> CAPS
  EXT --> CM
  EXT --> SNAP
  SPQ --> CM
  SPQ -.-> CAPS
```

SPQ ships all six of its CRDs in its own package and depends on no other package's CRD.

---

## 3. Rules for all three components

### 3.1 The gate

| Rule | Detail |
|---|---|
| **What goes in the required list** | **Every** CRD version from another package that the pod's code uses, typed or through a dynamic client. Each entry is required, or required only while its `Capability` is activated. Not platform APIs. Not CRDs the component creates or ships itself. Not CRDs from a package that is installed after the component or that needs the component's CRDs to start (3.3). A CRD that exists only when a capability is on gets the `Capability` condition (3.2); until that is built, it is listed as an exception (4.2). A CRD that depends on the Supervisor type (e.g. NSX vs VPC) is never in the list; the code that uses it handles it (4.2) |
| **How to check** | `LIST` one object at the exact version (`limit=1`). That proves the version is served, RBAC allows it, and the owner's conversion webhook answers. Use a discovery check instead if the list would depend on a peer pod that might wait on us (3.3) |
| **Retries** | Backoff from 2s to 30s. Exit 1 after 10 minutes, and kubelet restarts the init container with backoff |
| **Visibility** | Log every attempt. Send an Event on the pod when the failure reason for an entry changes, and at most once every 2 minutes otherwise: what is missing, why (not served, forbidden, conversion failing), and which workflow needs it. Send a Normal Event when everything passes. Write each Event before moving on, not through an asynchronous broadcaster: the process exits right after the wait, and the last Events are the ones that matter |
| **Packaging** | Same image as the main container, run as a separate mode. Small resource requests. RBAC: `list` on the required resources and `create` on events |
| **Never gate a pod that serves webhooks** | Its webhooks would be down for the whole wait |

### 3.2 CRDs that depend on a capability (future)

No entry needs this today. This section says how to add one when it does.

#### Why the capability check in the code isn't enough

A capability says the **platform** supports a feature. Its value is computed from the Supervisor
release, the Kubernetes version, vCenter's capabilities and the capability's `activatedWhenRule`.
None of these is the version of another package. So a capability can be on while the package that
serves its CRD is still on the old version:

- the CRD is missing, or
- the CRD exists, but not at the version our new code uses. Capability names aren't tied to API
  versions, so moving from `v1alpha4` to `v1alpha5` under the same capability isn't visible to the
  capability check.

The two are already kept in step by hand: the Supervisor 2.0 capability list keeps
`supports_CSI_Backup_API` off until the SnapshotMetadataService CRD is available.

So the capability decides **whether** the CRD is needed, and the gate still checks that it's
**served**.

#### The condition

```go
type Requirement struct {
	GVR        schema.GroupVersionResource
	Check      Check
	Capability string // optional; the gate waits for this entry only if the capability is on
	Reason     string
}
```

- The gate reads the Capabilities CR. Capability on: wait for the entry. Off: skip it.
- `Capability` uses the same constants as `IsFSSEnabled` (`common.WCPFeatureStates`), so the gate
  and the driver agree on names.

#### Late enablement: the whole Deployment must roll, not just the container

Today, when a capability turns on while CSI is running, `HandleLateEnablementOfCapability` notices
within 2 minutes and calls `os.Exit(1)` (`k8sorchestrator.go`). Kubelet then restarts only
that container. Init containers run once per pod:

| Event | What happens | Gate runs again? |
|---|---|---|
| A container exits (`os.Exit`, crash, liveness kill, OOM) | Kubelet restarts that container in the same pod | **No** |
| The pod is replaced (rolling update, delete, eviction, node drain or reboot) | A new pod starts from the beginning | **Yes** |

Why this matters once an entry has a `Capability`:

1. **The gate is skipped exactly when it's needed.** The pod started with the capability off, so
   the gate skipped that CRD. After the in-place restart, the feature's code starts with nothing
   having checked its CRD. That brings back the original failures (hang, crash loop, a workflow
   failing halfway), now in a pod that looks healthy.
2. **No rolling-update safety.** Every replica runs its own 2-minute watcher, so all replicas restart
   within about 2 minutes of each other, and nothing keeps an old pod serving. A rollout replaces
   one pod at a time, and the old pods serve until the new ones pass the gate.
3. **Visible.** A rollout shows up as a new ReplicaSet with a reason, and a pod in `Init` if the
   CRD is late. A container restart only shows a restart count.

#### Ways to roll the Deployment

| Option | How | Verdict |
|---|---|---|
| **A. Patch our own Deployment's pod template** | Set an annotation on `spec.template`. That is what `kubectl rollout restart` does. vm-operator does this in its `Restart()` helper | **Chosen** |
| B. Render capability values into the pod template in the package (ytt) | The Addon re-renders when the Capabilities CR changes, so the annotation changes | Rejected. The package would need its own copy of the driver's list of gating capabilities, and the two must agree |
| C. Delete or evict our own pod | The ReplicaSet creates a replacement | Rejected. The old pod is gone before the new one is ready, and with 2 replicas both can go at once |
| D. Check the CRD in-process, then exit | Run `apigate.Wait` for that entry inside the running container, and exit once it passes | Rejected. Works, but restarts every replica in place at about the same time. The wait sits inside a container that looks healthy |

#### Option A in detail

- **Detection stays as it is.** `HandleLateEnablementOfCapability` already compares the value the
  process started with to the current CR. Only the action changes.
- **Only capabilities that gate an entry** roll the Deployment. Others keep today's `os.Exit(1)`.
  They have no CRD to check, so a container restart is enough.
- **The action:** patch the `vsphere-csi-controller` Deployment, then keep running with the value
  the process started with. Don't exit. The rollout replaces the pod.
- **The value is a short hash, not a list:**
  `csi.vsphere.vmware.com/gate-capabilities: "3f9a1c0e7b2d"`, the first 12 hex characters of a
  SHA-256 over the sorted `name=true|false` pairs of the capabilities named in the requirements.
  - **Fixed size.** It doesn't grow as capabilities are added.
  - **Idempotent.** Every container in every replica computes the same value. Patch only if the
    value differs, so only the first patch changes the template and there is one rollout.
  - **Changes only when it matters,** when a gating capability changes.
  - The readable list of what changed goes into the log and an Event, not into the annotation.
- **Greenfield:** no capability changes, so no patch and no extra rollout.
- **RBAC:** a Role in `vmware-system-csi` with `get, patch` on `deployments`,
  `resourceNames: [vsphere-csi-controller]`.
- **kapp:** CSI's Deployment is kapp-managed, and kapp would likely remove an annotation it didn't
  render, which would roll the pods again. Add a `copy` rebase rule for
  `[spec, template, metadata, annotations, csi.vsphere.vmware.com/gate-capabilities]` to
  `package/bundle/config/kapp-config.yaml`. The file already has a rule of this kind for
  `csi-feature-states`.
- **Fallback:** if the patch keeps failing (retry with backoff), call `os.Exit(1)`, which is today's
  behaviour.

```go
// pkg/apigate/rollout.go
const GateCapabilitiesAnnotation = "csi.vsphere.vmware.com/gate-capabilities"

// CapabilitiesHash hashes the capabilities named in Requirements: fixed length, same on every replica.
func CapabilitiesHash(caps map[string]bool) string

// RequestRollout sets the annotation on the controller Deployment's pod template, if it differs.
func RequestRollout(ctx context.Context, c client.Client, hash, reason string) error

// In HandleLateEnablementOfCapability, where it calls os.Exit(1) today:
if apigate.IsGating(capability) {
	if err := apigate.RequestRollout(ctx, c, apigate.CapabilitiesHash(current), reason); err == nil {
		return // keep running; the rollout replaces this pod
	}
}
os.Exit(1)
```

The first entry that sets `Capability` must add all of this together. The field alone leaves the
late-enablement gap open.

### 3.3 No wait cycles

A cycle happens when A's gate waits on B and B's gate waits on A. That includes the indirect case
where A's check needs B's conversion webhook and B's pod is waiting. Two things make a cycle
possible for us:

- **CSI creates its CRDs at runtime**, so a new CSI CRD version exists only after the new CSI
  syncer runs.
- **SPQ serves the conversion webhook for its own CRDs.**

A cycle can also go through the install order. On greenfield the bootstrapper installs one
package at a time and stops at the first one that doesn't reconcile, so a package installed after
CSI can't serve a CRD CSI's gate waits for.

Rules:

- Nothing CSI's gate waits on may wait on a CRD that CSI creates.
- Nothing CSI's gate waits on may be installed after CSI.
- Check a peer's CRD with discovery only, unless the list is truly needed.
- SPQ has no gate.

The first version of the gate broke both rules. It required mobility-operator's v1alpha4 CRDs and
CAPI `Cluster` v1beta2:

- mobility-operator crash-loops until the syncer creates `CnsRegisterVolume`, and the syncer runs
  only after the gate passes;
- both mobility-operator and VKS are installed after CSI.

Greenfield deadlocked: the CSI package never reconciled, so neither package was installed. The code
that uses these CRDs now waits for them itself (4.2).

### 3.4 CI checks

| Check | What it catches |
|---|---|
| **Required-list test** (per component) | Code uses a CRD version from another package that isn't in the required list |
| **After-CSI guard** (CSI) | A requirement on an API group of a package that comes up after CSI (mobility-operator, CAPI) |
| **Version-skew tests** (envtest, as the guideline asks) | Peer CRD absent, or at the previous release's version: the component waits or degrades, doesn't crash, and converges once the CRD is installed |
| **CRD schema diff against the previous release** (for CRDs we own) | Removed versions, removed or renamed fields, newly required fields |

### 3.5 Rules for the CRDs we own

Other teams depend on our CRDs (see section 7). As owners:

1. **Never stop serving a version** while any supported upgrade source or any client still uses it.
2. **Fields are added, and optional.** Never remove, rename, retype, or add a **required** field.
   An old client writing to a newer CRD would get HTTP 422 on every write.
3. **Every change must converge.** A window during the rollout is fine, for example the old SPQ pod
   answering conversion for a version it doesn't know yet. What isn't fine is a state where the new
   pods can never become ready.
4. **Drop an old version with a storage-version migration**, not by just removing it.

---

## 4. Blueprint: vSphere CSI

### 4.1 Where the gate goes

| Workload | Containers | Gate |
|---|---|---|
| `vsphere-csi-controller` Deployment | driver, provisioner, attacher, resizer, snapshotter, syncer, liveness-probe | **Init container `api-gate`** |
| `vsphere-csi-webhook` Deployment | webhook | **None.** It serves webhooks and has no required CRD. Its only external lookup (VSphereCluster) already falls back to a direct call |

### 4.2 Required list (Supervisor flavor)

| CRD | Version | Owner | Needed by | Check |
|---|---|---|---|---|
| StorageQuotaPeriodicSync | v1alpha1 | SPQ | syncer: quota periodic sync | List |
| StoragePolicyQuota | v1alpha2, v1alpha3 | SPQ | syncer: quota reconciler (v1alpha3), StoragePolicyInfo controller (v1alpha2) | List |
| StoragePolicyUsage | v1alpha3 | SPQ | driver + syncer: quota usage | List |
| StoragePolicyReservation | v1alpha2 | SPQ | syncer: reservations | List |
| Zone, AvailabilityZone | v1alpha1 | supervisor-apis | driver: CreateVolume placement; topology | List |
| VirtualMachine | v1alpha2, v1alpha5 | vm-operator | syncer: VM volume attach, batch attach, register | **Discovery** (listing would need vm-operator's conversion webhook; vm-operator may wait on CSI CRDs) |
| VirtualMachineSnapshot | v1alpha5 | vm-operator | syncer: VM snapshot controller | **Discovery** (same reason) |
| EncryptionClass | v1alpha1 | vm-operator | syncer: BYOK PVC controller | **Discovery** (same reason) |
| Certificate (cert-manager) | v1 | cert-manager | syncer: certificate cascade controller, no feature flag | **Discovery** (cert-manager objects ship in the CSI manifest, so it is always installed) |
| CBTConfig | v1alpha1 | Data Protection service | syncer: CBT enablement controller and periodic CBT sync | **Discovery** (only the CRD matters, not any CR). Required only while `supports_CSI_Backup_API` is activated |
| SnapshotMetadataService | v1beta1 | external-snapshot-metadata Addon | syncer: snapshot metadata service CR sync | **Discovery**. Required only while `supports_CSI_Backup_API` is activated: the Addon installs the CRD only then |

vm-operator is installed on every Supervisor, before CSI, so its CRDs are plain hard requirements.

**Never in the list: CRDs from packages that come up after CSI.** These would deadlock the gate
(3.3). The code that uses them waits for the version itself, without crashing or giving up:

| CRD | Version | Owner | Why not required | How the code waits |
|---|---|---|---|---|
| VirtualMachineInfraMigration, VolumeMigration | v1alpha4 | mobility-operator | Installed after CSI, and crash-loops until the syncer creates `CnsRegisterVolume` | The migration watcher treats a 404 as "CR deleted" only when discovery serves the version and a second read still returns 404 (the version may have become served between the two). Otherwise it keeps polling, so watchers for annotated PVCs found at startup resume once mobility-operator serves the version. Concurrent discovery checks share one request, and a "not served" answer is reused by all watchers for 30s. At watcher start, if CNSVolumeInfo already records `Complete` or `Infeasible` for the target and the version is not served (or the discovery check fails), the watcher leaves the result as it is and waits; once the CR can be read it decides as usual. So the syncer restart during an upgrade neither overwrites finished results with `InProgress` nor misses a new generation of the CR |
| Cluster (CAPI) | v1beta2 | VKS | Installed after CSI | The namespace controller adds its guest-cluster deletion watch once the kind is served, polling every 30s, then stops polling. Full sync's Cluster lookups fail and are retried on the next cycle |

**Never in the list: CRDs that depend on the Supervisor type.** A CRD that exists only for one
networking type can't be a requirement: on a Supervisor of another type it is never installed, and
the gate would wait forever. The code that uses it must handle this explicitly:

1. Decide from the Supervisor type whether the CRD applies. If it doesn't, don't start the
   informer or the workflow.
2. If it applies, check that the version is served before starting the informer.
3. If it isn't served yet, log, send an Event and retry with backoff. Never crash, never hang.

| CRD | Exists on |
|---|---|
| NetworkInfo, NamespaceNetworkInfo, VirtualNetwork | NSX Supervisors |
| VPCNetworkConfiguration | VPC Supervisors |
| NetworkSettings | Supervisors using net-operator (VDS) |

**In the list, but only while a capability is activated.** `CBTConfig` and `SnapshotMetadataService`
carry `Capability: supports_CSI_Backup_API`. The gate reads the live `Capabilities` resource on every
pass and skips the entry while the capability is not activated, or the resource or the capability
is missing. It does not skip when the resource can't be read: that is a failure and is retried.
The capability can be off on a Supervisor, for example while the feature is still in test, and
its Addon installs nothing then, so a plain entry would block CSI forever. A skipped entry is
not rechecked later in the same run: if the capability turns on afterwards, the existing guards
in the code cover it, and the Deployment rollout in 3.2 is still the follow-up for the other
capability entries.

**Not in the list yet: CRDs that depend on a capability and have no gate entry.** These keep today's guards until 3.2 is
built, and will be its first users:

| CRD | Exists when | Condition it needs |
|---|---|---|
| FileVolume, FileVolumeService | File Volume Service is on | `Capability: VsanFileVolumeService` |
| NodeMapping, PodVMPlacement | PodVM v2 is on | `Capability: PodVMV2Support` |
| ConfigExport | Core addon management is activated | `Capability: core_addon_management` |

**VKS.** VKS is installed on every Supervisor, but after CSI, so CAPI `Cluster` (v1beta2) is not
required (see above). VSphereCluster is not listed: only the webhook pod reads it, and the webhook
pod is not gated. What the webhook should do is still open (section 9).

The required-list test lists all of these by name, each with its reason, so it can tell "handled
on purpose" from "forgotten". Supervisor-type and after-CSI entries stay there permanently.
Capability entries move into `Requirements` as 3.2 is built.

### 4.3 Code

A new package `pkg/apigate`:

```go
type Check int

const (
	ListCheck      Check = iota // list 1 object at the exact version
	DiscoveryCheck              // version is served; nothing else
)

type Requirement struct {
	GVR    schema.GroupVersionResource
	Check  Check
	Reason string // workflow that needs it; shown in logs and Events
	// Capability string is added later; see 3.2.
}

// Wait returns nil once every requirement passes, or an error when ctx expires.
func Wait(ctx context.Context, dyn dynamic.Interface, disc discovery.DiscoveryInterface,
	reqs []Requirement, rec Recorder) error
```

`Wait` reports each failure as one of:

- "version not served": a 404 from a dynamic list, or NoMatch;
- "forbidden": RBAC;
- "conversion webhook failing";
- the raw error.

The list lives in `pkg/apigate/requirements.go`. Each entry takes its group and version from the
same place the code does, never from a retyped string:

- **Typed objects:** from the imported API package, e.g.
  `storagepolicyv1alpha3.GroupVersion.WithResource("storagepolicyquotas")`.
- **Dynamic clients:** from shared GVR variables in `pkg/apigate` (e.g. `ZonesGVR`,
  `AvailabilityZonesGVR`). The code uses these instead of its own literals. Today the literals are
  repeated in `topology.go`, `common/util.go` and `storage_policy_quota_reconciler.go`.

```go
var Requirements = []Requirement{
	{GVR: storagepolicyv1alpha3.GroupVersion.WithResource("storagepolicyquotas"),
		Check: ListCheck, Reason: "syncer: quota reconciler"},
	{GVR: ZonesGVR,
		Check: ListCheck, Reason: "driver: CreateVolume placement"},
	{GVR: vmoperatorv1alpha5.GroupVersion.WithResource("virtualmachinesnapshots"),
		Check: DiscoveryCheck, Reason: "syncer: VM snapshot controller"},
	// ...
}
```

One entry per version: if the code uses both v1alpha1 and v1alpha2, both are listed.

A new mode in the existing syncer binary (`cmd/syncer/main.go`, next to `METADATA_SYNC` and
`WEBHOOK_SERVER`):

```go
if *operationMode == "API_GATE" {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if err := apigate.Wait(ctx, dyn, disc, apigate.Requirements, podEvents()); err != nil {
		log.Errorf("API gate: %v", err)
		os.Exit(1)
	}
	os.Exit(0)
}
```

Manifest (the controller Deployment in the Supervisor 2.0 CSI package):

```yaml
initContainers:
  - name: api-gate
    image: <syncer image>
    args: ["--operation-mode=API_GATE"]
    env:
      - {name: POD_NAME, valueFrom: {fieldRef: {fieldPath: metadata.name}}}
      - {name: POD_NAMESPACE, valueFrom: {fieldRef: {fieldPath: metadata.namespace}}}
      - {name: POD_UID, valueFrom: {fieldRef: {fieldPath: metadata.uid}}}
    resources: {requests: {cpu: 10m, memory: 32Mi}}
```

**Required-list tests**, in `pkg/apigate`:

1. **Imports.** Parse every non-test `.go` file under `pkg/` and `cmd/`, and collect imports of
   other packages' API types (`pkg/apis/cnsoperator/storagepolicy/v1alpha*`, vm-operator API
   packages, and others). Each imported group/version must be in `Requirements`.
   - Example: the quota reconciler moved from `storagepolicy/v1alpha1` to `v1alpha3`.
     The test fails until v1alpha3 is listed.
   - This uses imports, not the scheme, because `pkg/apis/cnsoperator/register.go` registers every
     SPQ version whether or not the code uses it.
2. **No stray GVR literals.** Fail if a `schema.GroupVersionResource{…}` literal with an external
   group appears outside `pkg/apigate`.

### 4.4 What it looks like when a dependency is late

```text
$ kubectl get pods -n vmware-system-csi
vsphere-csi-controller-7d9f…-abcde   0/8   Init:0/1   0   4m    ← new, waiting
vsphere-csi-controller-6c4b…-fghij   8/8   Running    0   2d    ← old, still serving
vsphere-csi-controller-6c4b…-klmno   8/8   Running    0   2d

Warning  WaitingForAPI  cns.vmware.com/v1alpha4, Resource=storagepolicyquotas is not usable
                        (version not served); needed by syncer: quota reconciler
```

### 4.5 CSI code changes that go with the gate

| # | Change | Why | Where |
|---|---|---|---|
| 1 | Add the init container, `pkg/apigate`, and the required-list test | The gate itself | CSI repo + package |
| 2 | The skip while a capability is not activated is done (`Requirement.Capability`). Still to do: the Deployment rollout on late enablement (3.2), before any entry relies on it | A container restart skips the gate | `pkg/apigate`, `k8sorchestrator.go`, CSI package RBAC and `kapp-config.yaml` |
| 3 | Put a timeout on the Zone informer wait, and make the retry work | It waits forever on a context that is never cancelled; with the gate it shouldn't trigger, but a broken list must fail, not hang. A failed attempt must not reset a `sync.Once` from inside its own `Do` (a fatal error), and the retry needs a new informer: a stopped one can't be run again, and the cached factory returns the same one | `k8sorchestrator/topology.go`, `pkg/kubernetes/dynamicInformers.go` |
| 4 | Fix AvailabilityZone "not registered" detection | It tests NoMatch, but a dynamic list returns 404, so the branch never runs | `pkg/csi/service/common/util.go`, `topology.go` |
| 5 | Read StoragePolicyQuota at v1alpha3 in the quota reconciler, with a bounded wait | v1alpha3 is SPQ's storage version, so no conversion is needed. Today it waits forever on a channel that is never closed. Each attempt uses a private informer, because the caller stops it on failure and retries, and a stopped informer from the cached factory can't be started again | `pkg/syncer/storage_policy_quota_reconciler.go` |
| 6 | Never write an older CRD spec over a newer one | During a rolling upgrade an old pod can overwrite the CRD with its older spec and drop fields | `pkg/kubernetes/kubernetes.go` |
| 7 | Add a conversion webhook before any CNS CRD gets a second version | All CNS CRDs are single-version v1alpha1 with no conversion webhook | — |

---

## 5. Blueprint: storage-policy-quota

### 5.1 No gate

| Fact | Consequence |
|---|---|
| Ships all six of its CRDs in its own package | kapp applies them before the pods |
| Depends on no other package's CRD (only cert-manager and Capabilities, both platform) | Nothing to wait for |
| Serves admission and the conversion webhook for its own CRDs | A gate would take down admission and conversion for every client during the wait |
| Moving to `strategy: Recreate` | No old pod overlaps the new one, so a waiting pod would be an outage |

### 5.2 As a CRD owner

| CRD | Served | Stored |
|---|---|---|
| StoragePolicyQuota, StorageQuota, StoragePolicyUsage | v1alpha1, v1alpha2, v1alpha3 | v1alpha3 |
| StoragePolicyReservation | v1alpha2 | v1alpha2 |
| StorageQuotaPeriodicSync, StorageResourceEnvelope | v1alpha1 | v1alpha1 |

- **Keep v1alpha1 and v1alpha2 served.** Clients read them: see section 7.
- **Every read or write at v1alpha1 or v1alpha2 goes through SPQ's conversion webhook.** While SPQ
  is down, clients that start fail their cache sync. Two things reduce that dependency:
  - ask clients to read at v1alpha3;
  - run a storage-version migration, so every object is stored at v1alpha3.
- **Adding a version** (rule 3.5.3): with `Recreate`, the new pod comes up alone and serves
  conversion itself, so the rollout converges. Without `Recreate` it may not.
- **Dropping a version:** storage-version migration first; then remove it only when section 7 shows
  no client and no supported upgrade source uses it.

### 5.3 Work

| # | Change | Where |
|---|---|---|
| 1 | `strategy: Recreate` | SPQ |
| 2 | CRD schema-diff check against the previous release | SPQ |
| 3 | Storage-version migration to v1alpha3 | SPQ |
| 4 | Ask clients to read at v1alpha3 | client tickets |

---

## 6. Blueprint: storage-policy-quota-extensions

### 6.1 Gate

| Fact | Consequence |
|---|---|
| Single replica; the 2.0 package has TCP readiness and liveness probes on 9895 | A wait inside the process would be killed by liveness after ~40s, so use an init container |
| Serves no admission webhook itself (SPQ calls it over HTTPS) | Gating is allowed. While it waits, SPQ denies PVC create, PVC resize, VAC change and VolumeSnapshot create; that happens during any rollout of a single replica anyway |
| Its required CRDs come from CSI | CSI doesn't wait on the extension, so there's no cycle |

### 6.2 Required list

| CRD | Version | Owner | Needed by | Check |
|---|---|---|---|---|
| CnsVolumeMetadata | v1alpha1 | CSI | PVC and snapshot quota: guest-cluster ownership | List |
| CnsVolumeInfo | v1alpha1 | CSI | VAC change: snapshot size | List |

**Not in the list:** VirtualMachine and VSphereCluster (consumer lookup on VAC change). The
extension reads them at whatever version the server prefers, found through discovery, so it pins
no version and there's nothing to wait for. These already fail closed per request.

Keep the existing in-process CnsVolumeMetadata wait (bind first, return 503 until synced) as a backstop.

### 6.3 Work

| # | Change | Why | Where |
|---|---|---|---|
| 1 | Init container + required list + required-list test | The gate | EXT `cmd/`, package |
| 2 | Don't count a missing snapshot size as 0 | On an older CSI, a missing CnsVolumeInfo field under-reserves VAC changes, and the target policy can exceed its limit by the volume's snapshot size. Use the last known size, accept integer values | quota extension PVC handler |
| 3 | Timeout and request context on SPQ's HTTP client to the extension | A slow extension holds admission requests open | SPQ quota webhook client |

---

## 7. Who depends on our CRDs

This drives the owner rules in 3.5: these versions must stay served.

Other Supervisor components, VKS guest-cluster components and pvCSI in guest clusters read and
write our CRDs:

- **CSI CRDs** (all v1alpha1): attachment, registration and volume-metadata CRDs, `StoragePool`
  and the `StoragePolicyInfo` family.
- **SPQ CRDs**: StoragePolicyQuota, StoragePolicyUsage, StoragePolicyReservation and StorageQuota,
  at v1alpha1, v1alpha2 and v1alpha3 depending on the client.

Before dropping any version, list the clients that still use it.

Two client-side issues to raise with their owners:
- **vm-operator's batch-attach patch replaces the whole volume list.** If CSI's CRD is older, new
  fields are dropped silently.
- **Several clients crash at startup if a storage CRD can't be listed.** These clients run webhooks
  in the same process.

---

## 8. Work summary

| # | Item | Component |
|---|---|---|
| 1 | `apigate` package + API_GATE mode + init container + required-list test | CSI |
| 2 | Capability condition + Deployment rollout on late enablement (when first needed) | CSI |
| 3 | Zone wait timeout; AZ detection fix | CSI |
| 4 | Quota reconciler at v1alpha3 with bounded wait | CSI |
| 5 | No CRD downgrade during rolling upgrade | CSI |
| 6 | Init container + required list for the extension (reuse the gate design) | EXT |
| 7 | Snapshot size fix; SPQ → extension HTTP timeout | EXT, SPQ |
| 8 | `Recreate`; storage-version migration to v1alpha3 | SPQ |
| 9 | CRD schema-diff CI for CSI and SPQ CRDs | CSI, SPQ |
| 10 | Version-skew envtest tests | all three |
| 11 | Client tickets (read SPQ at v1alpha3; owner rules; the two issues in section 7) | — |

---

## 9. Open items

- Check that CSI's NSX and VPC code paths follow the three rules in 4.2: decide by Supervisor type,
  check before starting the informer, retry without crashing.
- The webhook pod's VSphereCluster informer is created at startup, and the pod is not gated. Decide
  what the webhook does when the CRD is missing or not yet served, and check what the informer
  does today in that case.
- Which component updates the Capabilities CR status during a 2.n upgrade, and when? On
  greenfield it is set from a static list.
- Who upgrades the `supervisor-apis` CRDs (Zone, AvailabilityZone) on 2.n? They are applied once at
  install.
- Re-check the VKS clients on a fresh clone.
- Ask the Addons team whether an Addon input can wait on a CRD's served versions. That would hold
  back a whole package upgrade, which is better than a pod in `Init` on a 1-node control plane.
