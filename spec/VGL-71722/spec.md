<!-- markdownlint-disable -->

# Attached-disk snapshot protection with PVC intent annotations, and VKS disk-mode migration

## 1. Problem

A Supervisor PVC is a CNS volume (an FCD). When it is attached to a VM, the disk has a **mode**:

- **Dependent** (persistent or nonpersistent): the disk is part of the VM's own snapshot chain. This is the default.
- **Independent** (persistent or nonpersistent): the disk is left out of VM snapshots.

CSI must not snapshot a disk while a VM has it attached in a dependent mode, because that snapshot conflicts with the VM's own snapshot chain on the same disk. A check alone is not enough: the disk can be attached between the check and the CNS call.

| Time | CSI CreateSnapshot | Batch attach controller |
|---|---|---|
| t1 | Reads the state: detached. Allows the snapshot. | |
| t2 | | Attaches the disk to `vm-a` as dependent persistent. |
| t3 | Calls CNS. The disk is now attached as dependent persistent. | |

**VKS node VMs are the exception.** VKS node PVCs are attached to VKS node VMs as dependent persistent today. vm-operator already rejects VM snapshots of VKS node VMs, so these disks have no VM snapshot chain to conflict with, and their online snapshots stay allowed.

## 2. Goals and non-goals

**Goals**

1. **Snapshot protection.** Block new snapshots of a disk while any VM that is not a VKS node has it attached in a dependent mode, with no race.
2. **VKS node exemption.** Keep online snapshots of PVCs attached to VKS node VMs as dependent persistent.
3. **VKS disk-mode migration.** Attach new PVCs on VKS node VMs as independent persistent (section 8).

**Non-goals**

- **No vCenter, CNS or ESX changes.** Everything is in Supervisor CSI.
- **No webhook-level blocking.** No admission webhook denies a request. CSI `CreateSnapshot` makes the only decision. The migration's webhook only mutates.
- **No out-of-band coverage.** Attaches or snapshots made directly in vCenter, on a host, or by another Supervisor are unsupported, and are neither detected nor prevented.
- **No in-place conversion.** The migration does not detach a running disk to change its mode.
- **No change to VM Service VM disks.** They stay dependent persistent unless the user picks an independent mode.
- **No change to existing snapshots or clones.** Delete, restore, clone and import follow today's rules.

**What users see**

| Action | Disk detached | Attached as dependent persistent to a VKS node VM | Attached in a dependent mode to any other VM | Attached in an independent mode |
|---|---|---|---|---|
| Create a new snapshot | Allowed | Allowed | **Blocked** | Allowed |
| Delete, restore, clone or import a snapshot | As today | As today | As today | As today |
| Retry a snapshot that already finished | Returns it | Returns it | Returns it | Returns it |

A powered-off VM still counts as attached. If any VM that is not a VKS node has a shared disk in a dependent mode, new snapshots of that disk are blocked.

## 3. What the PVC tells us today: nothing CSI can rely on

| Attachment | What is on the PVC today |
|---|---|
| Through `CnsNodeVMBatchAttachment` | `usedby-vm-<vmInstanceUUID>` from approach C of [Batch Attach: Closing the FCD stays attached after PVC delete race](https://vmw-confluence.broadcom.net/spaces/~skogta/pages/3175123659), with an **empty value**, so no disk mode. It is written **after** `CnsAttach`, so a crash in between leaves the disk attached with no annotation. |
| Through legacy `CnsNodeVmAttachment` | **No annotation.** New legacy attaches are refused once batch attach is enabled, but attachments made before that stay on their legacy CR until the volume is detached. vm-operator leaves these volumes out of the batch CR. |
| Either | The finalizer `cns.vmware.com/pvc-protection`. It is added after the attach, can be removed by hand, and is held by other CRs, so it does not tell CSI whether the disk is attached or in which mode. |

The attachment CRs are the only record of existing attachments. So the design has two parts:
- **Backfill (section 5):** convert every existing attachment, batch and legacy, into a PVC annotation that carries the disk mode and whether the VM is a VKS node.
- **Steady state (section 6):** from then on, the attach controller writes that annotation before every attach.

CSI then decides from the PVC alone (section 7).

## 4. PVC annotations

| Key | Value | Written by | Meaning |
|---|---|---|---|
| `cns.vmware.com/usedby-vm-<vmInstanceUUID>` | The disk mode, with `,vks-node` when it applies (see below). Examples: `dependent_persistent`, `dependent_persistent,vks-node`, `independent_persistent` | Backfill, and the batch attach controller **before** `CnsAttach` | This VM has the disk attached, or is about to |
| `cns.vmware.com/usedby-legacy-<biosUUID>` | `dependent_persistent` or `dependent_persistent,vks-node` | Backfill only | A legacy `CnsNodeVmAttachment` for this VM names the PVC |
| `cns.vmware.com/snapshotting-<VolumeSnapshotContent name>` | empty | CSI `CreateSnapshot`, **before** the CNS call | This snapshot is admitted and may be running in CNS |
| `cns.vmware.com/attach-state-synced` (name TBD) | `true` | Backfill | The existing attachments of this PVC have been converted |

**The `usedby` value** is `<mode>` or `<mode>,vks-node`:
- **Mode.** It comes from the batch spec `diskMode`, and always says dependent or independent:

  | Batch spec `diskMode` | Mode in the annotation |
  |---|---|
  | `persistent` | `dependent_persistent` |
  | `nonpersistent` | `dependent_nonpersistent` |
  | `independent_persistent` | `independent_persistent` |
  | `independent_nonpersistent` | `independent_nonpersistent` |

  A legacy attachment is always `dependent_persistent` (see the notes below).
- **`vks-node`.** Added only when the mode is `dependent_persistent` and the VM is a VKS node. The VKS rule is vm-operator's `HasCAPILabels`: the VM has a `capw.vmware.com/cluster.role` or `capv.vmware.com/cluster.role` label.

**Why VKS node VMs are exempt.** An FCD snapshot of a dependent disk conflicts with the VM's own snapshot chain. vm-operator's `VirtualMachineSnapshot` validator (`validateVMNotVKSNode`) rejects VM snapshots of any VM that `HasCAPILabels` matches, so a VKS node VM has no VM snapshot chain. Because the same rule is used, the VMs exempt here are exactly the VMs that cannot have VM snapshots.

**Why the flag is in the value, not in a separate key.** A PVC can be attached to several VMs. The flag describes one attachment, so it lives in that attachment's key and is written and removed with it.

**Finding the VM for the flag:**
- **Batch:** the batch CR has the VM's name (`CNSBatchAttachmentNameForVM`) and is in the same namespace. GET that `VirtualMachine`. The VM's `status.instanceUUID` must equal the CR's `spec.instanceUUID`. The backfill also reads the attached disk mode from this VM (section 5.3).
- **Legacy:** GET the `VirtualMachine` named by the legacy CR's controller owner reference (vm-operator always sets it, `createCNSAttachment`). The VM's `status.biosUUID` must equal the CR's `spec.nodeuuid`. `isVmCrPresent` is not used, because it lists every VM of the namespace on each call.
- **VM found but its status has no UUID yet** (`instanceUUID` for batch, `biosUUID` for legacy), for a dependent persistent mode: requeue. The state is transient, and a value written now is never revisited.
- **VM NotFound, UUID not matched, or a legacy CR with no controller owner:** no flag. That keeps snapshots blocked, which is the safe side.
- **Any other error:** requeue. The value must be right before it is written.

An attachment's VM never changes, so the flag only goes stale if someone changes the VM's CAPI labels, which is unsupported (section 10).

Notes:
- **Why a separate legacy key:** legacy CRs name the VM by BIOS UUID, not instance UUID. Also, the orphan cleanup in `cleanupcustomresources.go` removes the finalizer from a deleting PVC that has a `usedby-vm-*` key but is named by no batch CR. Under that prefix, a legacy-attached PVC would lose its finalizer while still attached.
- **Why legacy means dependent persistent:** legacy attaches call `CnsAttach` without a disk mode, and nothing in Kubernetes records the mode that was used. Treating it as dependent persistent can only block a snapshot, never allow a wrong one.
- **Length:** dynamic `VolumeSnapshotContent` names are `snapcontent-<uid>`, so the marker's name part is 61 characters, within the 63-character limit. `usedby-legacy-<biosUUID>` is 50.

## 5. Backfill of existing attachments

A one-time job in the syncer. It does not block CSI startup.

### 5.1 Finding the attachment CRs for a PVC

A PVC has no reference to the CRs that attach it. The CRs name the PVC:
- **`CnsNodeVMBatchAttachment`:** one per VM. It names its PVCs in `spec.volumes[].persistentVolumeClaim.claimName` and `status.volumeStatus[].persistentVolumeClaim.claimName`.
- **`CnsNodeVmAttachment` (legacy):** one per VM volume, named `<vmName>-<volumeName>`. It names its PVC in `spec.volumename`.

The backfill registers a field index on each kind, keyed by PVC name. Both kinds are namespaced, so a lookup is always within the PVC's namespace. Example, namespace `ns1`:

| CR | Names PVCs |
|---|---|
| `CnsNodeVMBatchAttachment` `cnsba-1` | `data-1`, `logs-1` |
| `CnsNodeVMBatchAttachment` `cnsba-2` | `data-1` (shared disk) |
| `CnsNodeVmAttachment` `vm-c-vol1` | `cache-1` |

| Index | PVC | CRs |
|---|---|---|
| batch, by `claimName` | `data-1` | `cnsba-1`, `cnsba-2` |
| batch, by `claimName` | `logs-1` | `cnsba-1` |
| legacy, by `spec.volumename` | `cache-1` | `vm-c-vol1` |

So the CRs for `ns1/data-1` are found with one cached list call: `List(InNamespace("ns1"), MatchingFields{"claimName": "data-1"})`. That call returns `cnsba-1` and `cnsba-2`. The informers keep the indexes current. They hold only references, and are registered only while the backfill is not finished.

### 5.2 Queues

- **Background:** every PVC that appears in either index, at a low rate, with no deadline.
- **Priority:** the PVC of every new `VolumeSnapshot` (`spec.source.persistentVolumeClaimName`). Workers empty this queue first.

A PVC that a worker cannot settle yet (a detach in progress, or an error) goes back to **the same queue** it came from, after a per-PVC backoff of 1 s doubling to 5 min. A priority PVC therefore stays in the priority queue, so the snapshot that waits for it is not sent behind the whole background queue. The backoff is reset when the PVC is resolved. A PVC that the informer already shows as synced is skipped, both when the background queue is filled and when a worker takes it, at no API cost.

### 5.3 Per PVC

Holding the PVC's `VolumeLock`, the lock the batch controller already uses:
1. GET the PVC from the API server. If it has `attach-state-synced`, stop.
2. Find the CRs that name it, from both indexes. Example: for `ns1/data-1`, the batch CRs `cnsba-1` and `cnsba-2`. GET each one from the API server, because the cache can be behind on deletes and status.
3. Apply the rules below. For every batch key, GET the VM. It gives the mode the disk is attached with (see the note on the attached mode below). For every key whose resulting mode is `dependent_persistent`, it also decides the `vks-node` flag (section 4).
4. Unless the PVC was requeued, write the missing keys and `attach-state-synced` in **one patch**. A PVC that no CR names gets only `attach-state-synced`.

**Batch CR rules:**

"In status" means a status entry with this `claimName` whose `cnsVolumeId` is this PVC's volume, or is empty. A status entry with a different `cnsVolumeId` belongs to an earlier PVC with the same name: ignore it.

| # | CR being deleted | In spec | In status | What it means | Action |
|---|---|---|---|---|---|
| 1 | No | Yes | No | Attach pending. An older release may also have attached the disk and crashed before writing the status. | Write `usedby-vm-<spec.instanceUUID>` with the stricter of the spec `diskMode` and the attached mode, and the `vks-node` flag from the VM (section 4) |
| 2 | No | Yes | Yes, `VolumeAttached` True | Attached | Same as row 1 |
| 3 | No | Yes | Yes, `VolumeAttached` False or missing | Attach failed or in progress. The disk can still be attached, for example when only the finalizer step failed. | Same as row 1 |
| 4 | No | No | Yes | Detach pending or in progress | **Requeue the PVC and stop** |
| 5 | No | No | No | Not attached to this VM | Nothing |
| 6 | Yes | Any | Any | Detach of every volume under way. The controller detaches every disk that vSphere shows on the VM and that is not in the spec, even ones missing from the status. | **Requeue the PVC and stop** |

Further notes:
- **Rows 1 to 3 overwrite a missing or empty value.** A value that is already set came from the new attach controller and is kept.
- **Empty `spec.instanceUUID`:** requeue.
- **Spec mode ahead of the attached mode.** The mode of an attached disk never changes. A user changes it by removing the volume and adding the PVC again with another mode, and vm-operator rejects a mode change under the same volume name, so this is usually a new name. vm-operator then updates the batch spec at once, and the batch controller detaches and attaches the disk again later. Until then the spec can say independent persistent while the disk is still attached as dependent persistent. The batch status has no disk mode, so the batch CR alone cannot tell.
  - **Where the attached mode comes from.** The `status.volumes[].diskMode` of the VM, which vm-operator fills in from the disk that vSphere reports. The backfill already reads the VM for the `vks-node` flag, so this costs no extra call.
  - **Which status entry.** An entry whose name is the volume name in the batch spec, or whose `diskUUID` is any of the `diskUUID`s that the batch status recorded for this PVC. The second match finds a disk that is still attached under the name it had before it was added again. An entry whose `diskUUID` is not one of the recorded ones is another disk that had the same name: ignore it. When several entries match, take the strictest mode.
  - **Which recorded `diskUUID`s.** Every non-empty `diskUUID` of every "in status" entry of the PVC, not only the first one. In this window the batch status can have two entries for the PVC, because its list key is the volume name, not the PVC: the entry of the new name, which has no `diskUUID` while its attach waits for the old disk to detach, and the `<name>:detaching` entry of the old disk, which has it. Their order is not fixed, so reading only the first entry could miss the disk and write the spec mode.
  - **What is written.** The stricter of the spec mode and the attached mode, in the order dependent nonpersistent, dependent persistent, independent. The `vks-node` flag is decided on that mode.
  - **When the attached mode is not known.** The VM is not found or does not match the CR's instance UUID, the status has no entry for the volume, or the entry has no `diskMode` yet. The spec mode is written, and the log says why. The window then stays open, which is a known limit (section 10).

**Legacy CR rules:**

| Legacy CR | Action |
|---|---|
| Not being deleted, attached or not | Write `usedby-legacy-<spec.nodeuuid>: dependent_persistent`, or `dependent_persistent,vks-node` if the VM is a VKS node. A legacy CR that is not attached can no longer attach, but an old release might have attached the disk and crashed before updating the status. |
| Being deleted (a detach is under way) | **Requeue the PVC and stop** |
| `status.metadata.cnsVolumeId` is set and is not this PVC's volume | Ignore, even when the CR is being deleted: it belongs to an earlier PVC with the same name |
| Not being deleted, and a batch CR for the **same VM** names the PVC in its spec (batch rows 1 to 3) | **Skip the legacy CR** and write only the batch key: the batch CR takes precedence. The same VM means the `VirtualMachine` named like the batch CR has `status.biosUUID` equal to the legacy `spec.nodeuuid`. If that VM is NotFound, write both keys (the safe side). On any other error, requeue. Rows that requeue are checked first. |

**A PVC named by both kinds of CR.** vm-operator keeps a volume on its legacy CR only while the legacy CR names the same PVC as the VM spec (`categorizeVolumeSpecs`). If the user changes the PVC behind a volume name, vm-operator deletes the legacy CR (`attachmentsToDelete`) and puts the new PVC in the batch spec in the same reconcile. A legacy CR whose delete failed, or that is waiting for its detach, can therefore name a PVC that the batch CR of the same VM names too. While the legacy CR is being deleted the requeue row applies. If it is not being deleted, the batch CR wins, as in the table. A legacy CR and a batch CR on **different** VMs are separate attachments, and both keys are written.

**A PVC that is not bound to a PV.** Its volume ID is not known. If a CR names it, requeue; if no CR names it, write only `attach-state-synced`. A PV that is not in the cache yet also requeues.

**A batch CR that is being deleted** requeues only when it names the PVC in its spec, or in a status entry that counts as "in status". A deleting CR that names only an earlier PVC with the same name is ignored.

### 5.4 Backfill sequences

**A. Background: an attached batch PVC.** `data-1` is shared by two VMs. `cnsba-1` (VM Service VM `vm-a`) attaches it as dependent persistent, and `cnsba-2` (VM `vm-b`) as independent persistent.

```mermaid
sequenceDiagram
    autonumber
    participant W as Backfill worker
    participant I as Index (informer cache)
    participant P as PVC ns1/data-1
    participant B as Batch CRs cnsba-1, cnsba-2
    participant M as VirtualMachines vm-a, vm-b
    W->>W: Take VolumeLock ns1/data-1
    W->>P: GET
    P-->>W: No attach-state-synced. usedby-vm-uuid-a is empty.
    W->>I: Batch CRs with claimName data-1, legacy CRs with volumename data-1
    I-->>W: cnsba-1, cnsba-2. No legacy CRs.
    W->>B: GET cnsba-1
    B-->>W: data-1 in spec (persistent) and in status. Not deleting.
    W->>M: GET vm-a
    M-->>W: No CAPI cluster.role label. Not a VKS node. Status volume data: Persistent.
    W->>B: GET cnsba-2
    B-->>W: data-1 in spec (independent_persistent) and in status. Not deleting.
    W->>M: GET vm-b
    M-->>W: Status volume data: IndependentPersistent.
    W->>P: PATCH usedby-vm-uuid-a: dependent_persistent, usedby-vm-uuid-b: independent_persistent, attach-state-synced: true
    P-->>W: OK
    W->>W: Release VolumeLock
```

1. Take the PVC's `VolumeLock`, so no attach or detach of `data-1` runs at the same time.
2. GET the PVC from the API server.
3. It has no `attach-state-synced`, so it has not been converted. Its existing `usedby-vm-uuid-a` has an empty value.
4. Ask both indexes for the CRs that name `data-1` in `ns1`.
5. Two batch CRs, no legacy CRs.
6. GET `cnsba-1` from the API server.
7. Row 2: in spec as `persistent`, attached, not deleting. The mode is `dependent_persistent`.
8. GET the VM, which has the batch CR's name.
9. `vm-a` has no CAPI label, so the key gets no `vks-node` flag. Its status shows the volume as `Persistent`, the same as the spec, so the key stays `dependent_persistent`.
10. GET `cnsba-2`.
11. Row 2 again, with the spec mode `independent_persistent`.
12. GET `vm-b`.
13. Its status shows the volume as `IndependentPersistent`, the same as the spec, so the key is `independent_persistent`.
14. One patch fills in the empty value, adds the missing key for `vm-b`, and marks the PVC as synced.
15. The patch succeeds.
16. Release the lock.

**B. A snapshot of a PVC the backfill has not reached yet.**

```mermaid
sequenceDiagram
    autonumber
    participant U as User
    participant A as API server
    participant W as Backfill (syncer)
    participant X as external-snapshotter
    participant C as CSI CreateSnapshot
    participant P as PVC ns1/data-2
    U->>A: Create VolumeSnapshot snap-1, source data-2
    A-->>W: VolumeSnapshot CREATE event
    W->>W: Add ns1/data-2 to the priority queue
    X->>C: CreateSnapshot (snapcontent-1)
    C->>P: GET
    P-->>C: No attach-state-synced. Backfill not done.
    C-->>X: Unavailable
    W->>P: Resolve data-2 (steps in A). PATCH attach-state-synced: true
    X->>C: CreateSnapshot retry
    C->>P: GET
    P-->>C: Synced. No blocking usedby.
    C->>P: PATCH snapshotting-snapcontent-1 (section 7, step 4 onwards)
```

1. The user creates a VolumeSnapshot of `data-2`.
2. The syncer's VolumeSnapshot informer sees the create.
3. The backfill puts `data-2` at the front: workers empty the priority queue first.
4. The external-snapshotter creates the VSC and calls `CreateSnapshot`.
5. CSI GETs the PVC.
6. It is not marked, and the backfill is not done.
7. CSI returns `Unavailable` and writes nothing.
8. A worker resolves `data-2` as in A. It is not attached anywhere, so it gets only `attach-state-synced`.
9. The external-snapshotter retries.
10. CSI GETs the PVC again.
11. It is marked, and no `usedby` key blocks the snapshot.
12. CSI continues with section 7 from step 4.

**C. The backfill meets a detach in progress.** The VM spec no longer lists `data-1`, so `cnsba-1` no longer has it in spec, but still has it in status.

```mermaid
sequenceDiagram
    autonumber
    participant D as Batch attach controller
    participant W as Backfill worker
    participant B as Batch CR cnsba-1
    participant P as PVC ns1/data-1
    participant N as CNS
    D->>N: CnsDetach data-1 from vm-a
    N-->>D: Done
    D->>D: Take VolumeLock ns1/data-1
    D->>P: Remove usedby-vm-uuid-a and the finalizer
    D->>D: Release VolumeLock
    W->>W: Take VolumeLock ns1/data-1
    W->>P: GET: no attach-state-synced, no usedby
    W->>B: GET: data-1 not in spec, still in status (row 4)
    W->>W: Requeue data-1, write nothing, release VolumeLock
    D->>B: Save status without data-1
    W->>B: Later, under the lock: GET: data-1 in neither (row 5)
    W->>P: PATCH attach-state-synced: true
```

1. The controller detaches the disk.
2. CNS confirms.
3. The controller takes the PVC's lock.
4. It removes its `usedby-vm` key and the finalizer.
5. It releases the lock.
6. The backfill takes the lock.
7. The PVC has no `usedby` and is not marked.
8. `cnsba-1` still has `data-1` in status but not in spec: a detach is under way (row 4).
9. The backfill requeues `data-1` without writing.
10. The controller saves the status at the end of its reconcile.
11. Later the backfill tries again, now in row 5.
12. It marks the PVC as synced, with no `usedby` key.

Without the requeue at step 9, the backfill would write `usedby-vm` back after the detach had removed it, and nothing would remove it again.

**D. A legacy attachment on a VKS node, and its later detach.** `cache-1` is attached to the VKS node VM `vm-c` through the legacy CR `vm-c-vol1`.

```mermaid
sequenceDiagram
    autonumber
    participant W as Backfill worker
    participant I as Index (informer cache)
    participant P as PVC ns1/cache-1
    participant L as Legacy CR vm-c-vol1
    participant M as VirtualMachines in ns1
    participant G as Legacy controller
    participant N as CNS
    W->>W: Take VolumeLock ns1/cache-1
    W->>P: GET: no attach-state-synced, no usedby
    W->>I: Batch and legacy CRs that name cache-1
    I-->>W: Legacy CR vm-c-vol1
    W->>L: GET: not being deleted
    W->>M: Find the VM with biosUUID = spec.nodeuuid
    M-->>W: vm-c, with label capw.vmware.com/cluster.role
    W->>P: PATCH usedby-legacy-biosuuid-c: dependent_persistent,vks-node, attach-state-synced: true
    W->>W: Release VolumeLock
    Note over L,G: Later, the user removes the volume from vm-c, and vm-operator deletes vm-c-vol1
    G->>N: CnsDetach cache-1 from vm-c
    G->>G: Take VolumeLock ns1/cache-1
    G->>P: Remove usedby-legacy-biosuuid-c, then the finalizer
    G->>G: Release VolumeLock
    G->>L: Remove the CR finalizer
```

1. Take the PVC's lock.
2. The PVC is not marked and has no `usedby`, because the legacy path never wrote one.
3. Ask both indexes.
4. Only the legacy CR names `cache-1`.
5. GET it from the API server: it is not being deleted.
6. Find the VM whose BIOS UUID is the CR's `spec.nodeuuid`.
7. `vm-c` has a CAPI `cluster.role` label, so it is a VKS node.
8. Write the legacy key as `dependent_persistent,vks-node`, and mark the PVC as synced. Snapshots of `cache-1` stay allowed.
9. Release the lock.
10. After the volume is removed from the VM, the legacy controller detaches the disk.
11. It takes the PVC's lock.
12. It removes the legacy key, then its finalizer, as described in 6.2.
13. It releases the lock.
14. It removes the CR's finalizer, and the CR goes away.

If the backfill reads the CR at step 5 just before the delete, the lock orders steps 8 and 12. The key is written first and removed after the detach, so it cannot be left behind.

### 5.5 Done

The backfill is done when the background queue has been filled and every queue is idle: nothing waiting, nothing being processed, and no PVC waiting for a retry. Every PVC from the fill has then been synced, found already synced, or found gone. The backfill then writes "done" to a ConfigMap in the CSI namespace, stops its workers and stops the VolumeSnapshot feed. From then on, CSI ignores `attach-state-synced`, and the indexes are no longer registered after a restart.

- **No second confirming pass.** A CR that names a PVC that no longer exists is requeued on every pass, because the informer never shows that PVC as synced. A confirming pass would therefore never end.
- **Retries.** If the cached list of attachment CRs fails, or the ConfigMap write fails, it is retried with a delay of 1 s doubling to 5 min. Done is never written before a fill has succeeded.
- **One writer.** Only the backfill's main loop writes the ConfigMap, and the write is idempotent, so a later leader cannot create it twice.
- **A PVC that never settles** (for example a batch CR stuck deleting) keeps the backfill from finishing. CreateSnapshot returns `Unavailable` for any PVC without `attach-state-synced` until it settles. When a PVC's retry delay reaches the 5 min maximum, the backfill logs a warning that names it with the last reason, and the progress line lists up to 20 such PVCs.
- **Progress log.** One line after every 50 settled PVCs: counts by outcome, requeues, errors, the queue depth by tier, and the stuck PVCs.
- **Metrics are not part of the first version.** PVCs pending, PVCs synced, requeues by reason and the finish time are a follow-up.

### 5.6 Why this is safe

- **Only settled states are decided.** During a detach, the controller removes its key under the lock and saves the status change afterwards. A backfill that acted on that status entry could write the key back for good. Requeuing avoids this.
- **The cache can lag.** CRs that existed before the upgrade are in the indexes once the cache syncs, and the backfill waits for that. A batch CR the cache has not seen yet is a new attach, which writes its own `usedby-vm` under the same lock. New legacy CRs cannot attach.
- **Leader election** keeps the old leader, which attaches before annotating, from attaching while the backfill runs.

### 5.7 Time and load estimate

**Assumptions** (conservative):
- 50,000 PVCs, the supported scale, all attached, so all in the background queue.
- **5 API calls per PVC:** GET the PVC, GET 2 attachment CRs (most PVCs have 1; shared disks have more), GET the VM (for the `vks-node` flag and the attached mode), and 1 PATCH. There are no vCenter calls.
- The backfill has **its own client rate limiter**, separate from the syncer's default client (100 QPS, burst 100). So it cannot starve attach, detach or full sync. One limiter covers every per-PVC call (PVC GET and PATCH, attachment CR GETs, VM GETs). The VolumeSnapshot feed has a separate 20 QPS client for its start-up list and watch, which adds a small amount on top of the 20 QPS of the per-PVC work.
- 8 workers. At 100 ms per call under load, a PVC takes 0.5 s, so 8 workers can do 16 PVCs/s. Up to 80 QPS the rate limiter sets the speed; above that, the workers do.

| Backfill QPS | PVCs per second | Time for 50,000 PVCs | With 25% margin (requeues, leader restarts, cache sync) |
|---|---|---|---|
| 10 | 2 | 25,000 s ≈ 6.9 h | ≈ 8.7 h |
| **20 (proposed)** | **4** | **12,500 s ≈ 3.5 h** | **≈ 4.3 h** |
| 50 | 10 | 5,000 s ≈ 1.4 h | ≈ 1.7 h |
| 100 (syncer client default) | 16, limited by the 8 workers (20 with more workers) | 3,125 s ≈ 52 min (≈ 42 min with more workers) | ≈ 1.1 h (≈ 52 min with more workers) |

**Plan for about 4.5 hours at 20 QPS.** Typical numbers are lower: with 1 CR per PVC, a PVC takes 4 calls, so about 2.8 hours.

**Snapshots during the backfill.** A PVC in the priority queue is done in about 0.25 s at 20 QPS, so a single snapshot passes on its first or second external-snapshotter retry, within seconds. A burst of N new snapshots on unmarked PVCs takes N / 4 seconds to clear: 1,000 snapshots take about 4 minutes. The snapshotter's exponential retry backoff can add up to the same again for the last ones.

**Leader restarts lose almost nothing.** Progress is stored on each PVC. The new leader enqueues every PVC again, but skips those whose cached copy already has `attach-state-synced`, without an API call.

**API server and etcd load:**
- 50,000 patches over about 3.5 h, about 4 writes per second.
- About 120 bytes of annotations per PVC, about 6 MB in total in etcd.
- One PVC update event per PVC for each PVC watcher.

## 6. Steady state: attach and detach

### 6.1 Batch attach controller

**Attach**, under the PVC's `VolumeLock`. The attach makes the same check-then-conditional-write as the snapshot (section 7), with the roles swapped:
1. **Work out the value** (section 4). If the mode is `dependent_persistent`, GET the `VirtualMachine` with the batch CR's name and add `,vks-node` if it has a CAPI `cluster.role` label. If the VM is NotFound, add no flag. On any other error, requeue.
2. **Read the PVC.** If `usedby-vm-<uuid>` already holds this value, go to step 5: the check passed when it was written.
3. **Check.** If the mode is dependent and the value has no `vks-node`, and a **live** snapshot marker is present, requeue. Write nothing. A `vks-node` or independent attach does not wait for snapshots, because those snapshots are allowed anyway.
4. **Patch** `usedby-vm-<uuid>: <value>`, and remove any stale snapshot markers, in one merge patch carrying the resourceVersion from step 2. On a 409 conflict, go back to step 2 a bounded number of times, then requeue. If the patch fails, do not attach.
5. **Call `CnsAttach`**, then add the finalizer as today.

**Detach:** detach, then remove `usedby-vm-<uuid>`. This order is unchanged. The flag goes with the key.

**A. Dependent persistent attach to a VM Service VM that finds a leftover marker.**

```mermaid
sequenceDiagram
    autonumber
    participant B as Batch attach controller
    participant M as VirtualMachine vm-a
    participant P as PVC ns1/data-1
    participant V as VSC snapcontent-old
    participant N as CNS
    B->>B: Take VolumeLock ns1/data-1
    B->>M: GET
    M-->>B: No CAPI cluster.role label. Value is dependent_persistent.
    B->>P: GET (rv=20)
    P-->>B: No usedby-vm-uuid-a. Marker snapshotting-snapcontent-old.
    B->>V: GET
    V-->>B: readyToUse true, so the marker is stale
    B->>P: PATCH usedby-vm-uuid-a: dependent_persistent, remove snapshotting-snapcontent-old, rv=20
    P-->>B: OK (rv=21)
    B->>N: CnsAttach data-1 to vm-a as dependent persistent
    B->>P: Add finalizer cns.vmware.com/pvc-protection
    B->>B: Release VolumeLock
```

1. Take the PVC's lock.
2. The spec mode is `persistent`, so GET the VM.
3. `vm-a` is not a VKS node. The value is `dependent_persistent`, with no flag.
4. Read the PVC.
5. This VM's key is missing, so the check has not passed yet. There is one snapshot marker.
6. Look at the marker's VSC.
7. It is `readyToUse`, so the snapshot is finished and the marker is stale.
8. One patch adds this VM's key and removes the stale marker, conditional on rv=20.
9. The patch succeeds.
10. Attach the disk.
11. Add the finalizer, as today.
12. Release the lock.

If the marker were live, the controller would requeue after step 7 and write nothing. Section 7.1, "Snapshot first", shows that case.

**B. Attach that hits an unrelated write.** The VM read from step 1 is left out.

```mermaid
sequenceDiagram
    autonumber
    participant B as Batch attach controller
    participant O as Another PVC writer
    participant P as PVC ns1/data-1
    participant N as CNS
    B->>B: Take VolumeLock ns1/data-1
    B->>P: GET (rv=30). No marker.
    O->>P: Update, for example a label (rv=31)
    B->>P: PATCH usedby-vm-uuid-a: dependent_persistent, rv=30
    P-->>B: 409 Conflict
    B->>P: GET (rv=31). No marker.
    B->>P: PATCH usedby-vm-uuid-a: dependent_persistent, rv=31
    P-->>B: OK (rv=32)
    B->>N: CnsAttach data-1 to vm-a
    B->>B: Release VolumeLock
```

1. Take the PVC's lock.
2. Read the PVC: no snapshot marker.
3. Another component updates the PVC, which moves its resourceVersion on.
4. The controller patches, conditional on the version it checked.
5. The API server rejects it with a conflict.
6. Read the PVC again and check again: still no marker.
7. Patch, conditional on the new version.
8. It succeeds.
9. Attach the disk.
10. Release the lock.

After a bounded number of conflicts, the controller requeues the PVC instead of attaching.

**C. Detach.**

```mermaid
sequenceDiagram
    autonumber
    participant B as Batch attach controller
    participant N as CNS
    participant P as PVC ns1/data-1
    participant R as Batch CR cnsba-1
    B->>N: CnsDetach data-1 from vm-a
    N-->>B: Done
    B->>B: Take VolumeLock ns1/data-1
    B->>P: Remove usedby-vm-uuid-a
    B->>P: Remove finalizer, if no other usedby key or legacy CR remains
    B->>B: Release VolumeLock
    B->>R: Save status without data-1
```

1. Detach the disk.
2. CNS confirms.
3. Take the PVC's lock.
4. Remove this VM's key. The disk is now detached, so a snapshot may proceed.
5. Remove the finalizer if no other VM still uses the PVC, as today.
6. Release the lock.
7. Save the status at the end of the reconcile.

The key is removed only after the detach, so the PVC never shows "detached" while the disk is still attached.

**D. Attach to a VKS node while a snapshot runs.** VKS node VM `node-1` attaches `data-3`, which has a snapshot in flight.

```mermaid
sequenceDiagram
    autonumber
    participant C as CSI CreateSnapshot
    participant P as PVC ns1/data-3
    participant B as Batch attach controller
    participant M as VirtualMachine node-1
    participant N as CNS
    C->>P: GET (rv=40). No usedby.
    C->>P: PATCH snapshotting-snapcontent-b, rv=40
    P-->>C: OK (rv=41)
    C->>N: CreateSnapshot (derived ID)
    B->>M: GET
    M-->>B: Label capw.vmware.com/cluster.role. VKS node.
    B->>P: GET (rv=41). Live marker snapcontent-b.
    B->>P: PATCH usedby-vm-uuid-n: dependent_persistent,vks-node, rv=41
    P-->>B: OK (rv=42)
    B->>N: CnsAttach data-3 to node-1 as dependent persistent
    N-->>C: Snapshot done
    C->>P: Remove snapshotting-snapcontent-b
```

1. CSI reads the PVC: no VM has it.
2. CSI writes its marker, conditional on rv=40.
3. The write succeeds: the snapshot is admitted.
4. CSI calls CNS.
5. The attach controller GETs the VM.
6. `node-1` is a VKS node, so the value is `dependent_persistent,vks-node`.
7. The attach controller reads the PVC and sees a live marker.
8. The value has `vks-node`, so it does not wait. It writes its key, conditional on rv=41. The live marker stays.
9. The write succeeds.
10. It attaches the disk.
11. The snapshot finishes.
12. CSI removes its marker.

The same holds the other way round: if the attach writes first, CSI's re-read sees `dependent_persistent,vks-node` and allows the snapshot. Either way this matches today's behaviour for VKS node PVCs.

**A snapshot marker is stale** when its `VolumeSnapshotContent` is NotFound, or `readyToUse` is true, or it lacks `snapshot.storage.kubernetes.io/volumesnapshot-being-created`. The external-snapshotter sets that annotation before calling CreateSnapshot. It clears it only on a final result, and blocks deletion while it is set.

**Changes from today's code:**
1. Write `usedby-vm` **before** `CnsAttach`. Today the order is attach, annotation, finalizer. Approach C needs the same change.
2. Write the disk mode and the `vks-node` flag in the value. Today the value is empty.
3. Patch only this key, conditionally. Today `patchPVCAnnotations` copies every cached annotation into the patch, which can bring back a marker that was just removed.
4. Read the VM for dependent persistent attaches.

### 6.2 Legacy `CnsNodeVmAttachment` controller

It already refuses new attaches when batch attach is enabled, so it only detaches. One change: before it removes its PVC finalizer, it removes `usedby-legacy-<spec.nodeuuid>` under the PVC's `VolumeLock`. This applies after a successful detach, and when it deletes a CR that was never attached. The lock makes the backfill's step 3 and this removal take turns, so the backfill cannot write the key back after the detach.

## 7. Snapshot (CSI `CreateSnapshot`)

1. **Read the PVC from the API server, and confirm it is this volume's.** CSI maps the volume ID to a PVC name with an in-memory map. That map can still hold a deleted PVC whose name has been reused, so CSI checks that the PVC's PV has this volumeHandle and names this PVC (namespace, name and UID) as its claim. If there is no PVC for the volume yet, or any of these checks fails, CSI returns `Unavailable` and writes nothing. The read also gives a current resourceVersion for step 4. A cached copy would only lead to conflicts and retries.
2. **Already admitted?** If this snapshot's `snapshotting-<VSC>` marker is present, go to step 5. The marker exists only if the check passed when it was written.
3. **Check:**
   - any `usedby-vm-*` or `usedby-legacy-*` has a dependent mode (`dependent_persistent` or `dependent_nonpersistent`) **without** `vks-node`: reject with `FailedPrecondition`, and **write nothing**;
   - any `usedby-vm-*` has an empty value: return `Unavailable`;
   - the backfill is not done, and the PVC has no `attach-state-synced`: return `Unavailable`.
4. **Write this snapshot's marker** with a merge patch carrying the resourceVersion from step 1, after the existing snapshot-limit check, so a snapshot rejected by the limit never leaves a marker. On a 409 conflict, read the PVC again, confirm its UID is still the one from step 1 (otherwise return `Unavailable`), and run step 3 again, a bounded number of times, then return `Aborted`. The PV is not read again: a bound PVC's `spec.volumeName` cannot change, so a PVC with the same UID is still bound to the same PV.

Steps 2 and 3 also run once, read-only, on the PVC from step 1 before the snapshot-limit check, so a snapshot that cannot be admitted never costs a CNS query.
5. **Call CNS** with the snapshot ID derived from the CSI request name, passing the request context through.
6. **Remove the marker.** Return a final result only after the removal succeeds. Until then, return a non-final code, so the external-snapshotter retries.

CSI never returns a final gRPC code while its CNS task may still run. It returns `DeadlineExceeded`, `Unavailable` or `Aborted` instead, and the retry finds the same snapshot by its ID.

While protection is on, the code follows what CSI knows about the CNS CreateSnapshot task. Only a CreateSnapshot task known to have failed returns `Internal` (final); the marker is removed first (step 6). If that removal fails, CSI returns `Unavailable`. The marker stays, so the retry is admitted again and calls CNS again, as any retry of a failed snapshot does, while the marker still blocks attaches. A request deadline returns `DeadlineExceeded`. Every other failure returns `Unavailable`:
- a lost task wait, a failed CNS invoke, an operation-store or CNSVolumeInfo error;
- a failed CNS query: the volume details, the snapshot count for the limit check, or the lookup described below. A query task that fails is reported by cns-lib as a failed task too, but it says nothing about the snapshot. On a retry, the marker of an earlier attempt can be on the PVC while that attempt's CNS task is still running, so a failed query is never final;
- a failed read of the limit ConfigMap, because a retry can reach `CreateSnapshot` before the marker is known.

Without FCD transaction support, a retry resumes the CNS task recorded by an earlier attempt. If vCenter no longer has that task, CSI looks the snapshot up in CNS by name. Only a lookup that succeeds and does not find the snapshot counts as a failed task. A lookup that fails leaves the operation pending and returns `Unavailable`, so the retry looks again instead of starting a second CNS task. With FCD transaction support, every attempt calls CNS again with the same snapshot ID, and there is no lookup.

On a retry whose marker is already on the PVC, the snapshot-limit check is skipped, so the retry is not rejected by the snapshot it is retrying. CSI does not compare the ID CNS returns with the derived ID: the two cannot differ, so there is no check.

A retry whose snapshot already exists skips the snapshot-limit check too. This is the retry of a snapshot whose marker was removed but whose result never reached the external-snapshotter: the API server applied the removal but its reply to CSI was lost, or the external-snapshotter's deadline expired just as CSI returned. With FCD transaction support, the snapshot-limit query already returns the snapshot under its derived ID, so CSI recognises it without another query. Without FCD transaction support, CNS picks the ID, so the retry is checked as before. This applies with protection off too, where the same lost result was rejected by the limit.

**Why CSI writes its own marker** instead of relying on the external-snapshotter's PVC finalizer `snapshot.storage.kubernetes.io/pvc-as-source-protection`: the external-snapshotter removes that finalizer as soon as an in-flight `VolumeSnapshot` is deleted, while CNS may still be taking the snapshot. With no webhook to block that delete, an attach could then pass its check during the snapshot. Only CSI removes its marker, and only once its CNS task cannot still be running.

**A PVC that the backfill has not reached yet** gets `Unavailable` at step 3. Creating the `VolumeSnapshot` already put its PVC in the priority queue, so the backfill marks it within seconds, and the external-snapshotter's retry goes through. This applies both to attached PVCs and to PVCs that were never attached. Once the backfill is done, the marker is not needed: every attachment is either converted or made by the new attach order.

### 7.1 Why there is no race

**Snapshot first:**

```mermaid
sequenceDiagram
    autonumber
    participant C as CSI CreateSnapshot
    participant P as PVC data-1
    participant B as Batch attach controller
    participant N as CNS
    C->>P: GET (rv=10). No usedby.
    C->>P: Patch snapshotting-snapcontent-a, rv=10
    P-->>C: OK (rv=11)
    B->>P: GET (rv=11). Live marker snapcontent-a.
    B->>B: Requeue, write nothing
    C->>N: CreateSnapshot (derived ID)
    N-->>C: Done
    C->>P: Remove snapshotting-snapcontent-a (rv=12)
    B->>P: GET (rv=12). No marker.
    B->>P: Patch usedby-vm-uuid-a: dependent_persistent, rv=12
    P-->>B: OK (rv=13)
    B->>N: CnsAttach to vm-a as dependent persistent
```

1. CSI reads the PVC at rv=10: no VM has it.
2. CSI writes its marker, conditional on rv=10.
3. The write succeeds: the snapshot is admitted.
4. The attach controller (for VM Service VM `vm-a`) reads the PVC at rv=11 and sees a live marker.
5. It requeues and writes nothing.
6. CSI calls CNS.
7. CNS finishes the snapshot.
8. CSI removes its marker.
9. The attach controller tries again and finds no marker.
10. It writes its key, conditional on rv=12.
11. The write succeeds.
12. It attaches the disk as dependent persistent, after the snapshot is finished.

**Attach first:**

```mermaid
sequenceDiagram
    autonumber
    participant C as CSI CreateSnapshot
    participant P as PVC data-1
    participant B as Batch attach controller
    participant N as CNS
    C->>P: GET (rv=10). No usedby.
    B->>P: GET (rv=10). No marker.
    B->>P: Patch usedby-vm-uuid-a: dependent_persistent, rv=10
    P-->>B: OK (rv=11)
    B->>N: CnsAttach to vm-a
    C->>P: Patch snapshotting-snapcontent-a, rv=10
    P-->>C: 409 Conflict
    C->>P: GET (rv=11). usedby-vm-uuid-a is dependent_persistent, no vks-node.
    C-->>C: FailedPrecondition, nothing written
```

1. CSI reads the PVC at rv=10: no VM has it.
2. The attach controller reads the same version: no marker.
3. The attach controller writes its key first, conditional on rv=10.
4. Its write succeeds, and the PVC moves to rv=11.
5. It attaches the disk.
6. CSI writes its marker, conditional on rv=10.
7. The API server rejects it: the PVC is now at rv=11.
8. CSI reads again and sees the VM's dependent persistent key, with no `vks-node`.
9. CSI rejects the snapshot with `FailedPrecondition` and leaves nothing on the PVC.

Both sides write only on the resourceVersion they checked. From any shared version, one write wins. The other gets a conflict, reads again, and sees the winner's intent.

### 7.2 What CSI decides

| PVC shows | CSI |
|---|---|
| Any `usedby-vm-*` or `usedby-legacy-*` with a dependent mode and no `vks-node` | Reject |
| `usedby-vm-*` with an empty value | `Unavailable` |
| Backfill not done, and no `attach-state-synced` | `Unavailable` |
| Anything else, including `dependent_persistent,vks-node`, independent modes, or no `usedby` | Allow |

The PVC finalizer `cns.vmware.com/pvc-protection` plays no part in this decision.

## 8. VKS disk-mode migration

New PVCs on VKS node VMs are attached as **independent persistent**, because VKS does not need dependent mode for these disks. This changes the disk mode, so it is separate from the snapshot exemption. VKS node PVCs can be snapshotted in either mode: as dependent persistent through the `vks-node` flag, and as independent persistent after they move. Once a PVC has moved, its key is `usedby-vm-<uuid>: independent_persistent`, with no flag.

### 8.1 How the mode is chosen today

A VKS guest cluster's pvCSI attaches a PVC by adding it to the node VM's `spec.volumes`:

| Step | Component | What happens to the mode |
|---|---|---|
| 1 | pvCSI `ControllerPublishVolume` | Adds the PVC with **no mode**. pvCSI uses the `v1alpha2` VM API, which has no `diskMode` field. |
| 2 | VM operator mutating webhook | Fills an empty mode with **dependent persistent** (`Persistent`). |
| 3 | VM operator volumebatch controller | Copies the mode into `CnsNodeVMBatchAttachment`. |
| 4 | CSI batch attach controller | Writes `usedby-vm` with that mode, then attaches with it. |

```mermaid
flowchart TB
    P["pvCSI ControllerPublishVolume<br/>adds the PVC to the node VM, no diskMode"] --> W
    W["Mutating admission<br/>VM operator fills an empty diskMode<br/>proposed: CSI webhook adjusts it for VKS nodes"] --> VM
    VM["VirtualMachine spec.volumes<br/>diskMode stored, immutable from now on"] --> B
    B["VM operator volumebatch controller<br/>copies diskMode into the batch spec"] --> BA
    BA["CnsNodeVMBatchAttachment<br/>spec.volumes[].persistentVolumeClaim.diskMode"] --> C
    C["CSI batch attach controller<br/>writes usedby-vm with the mode, then attaches"] --> CNS["CNS batch attach"]
    style W stroke-width:3px
```

- **Only step 2 picks the mode.** Every later step copies what it is given. pvCSI cannot pick a mode, because its API version has no `diskMode` field.
- **The mode of an existing entry is immutable.** If the spec and the disk disagree, the batch controller detaches and attaches the disk again. So attached disks are not converted. A PVC moves only when it is **attached again**.
- **VM Service VMs must not change.** Their users may rely on dependent mode for VM snapshots.

### 8.2 A CSI mutating webhook on `VirtualMachine` (preferred)

The Supervisor CSI webhook gets a mutating webhook for `VirtualMachine` UPDATE. VM operator keeps its default, and CSI then changes that default for VKS node PVCs that pvCSI has just added. VM operator code does not change. The webhook only mutates and never denies, so it fits the no-blocking rule.

CSI changes a volume's `diskMode` from `Persistent` to `IndependentPersistent` only when all of these hold:

1. The feature state `attached-volume-snapshot-protection` is on.
2. The VM is a VKS node: it has a `capv.vmware.com/cluster.role` or `capw.vmware.com/cluster.role` label. This is the same rule as the `vks-node` flag.
3. The caller is pvCSI's service account (`<cluster>-pvcsi`, with a matching `VSphereCluster`).
4. The volume is a PVC with no `applicationType`, so Oracle RAC and WSFC volumes are skipped.
5. The volume is **new**: its name is not in the old VM's `spec.volumes`.
6. Its mode is exactly `Persistent`.

Three choices are worth calling out:

- **Act on `Persistent`, not on an empty mode.** VM operator fills empty modes only when its own feature gates and schema-upgrade checks pass. Acting after it means CSI inherits that gate without copying it.
- **The pvCSI caller check** shows that `Persistent` on a new entry is VM operator's default, not a user's choice. pvCSI's API cannot set a mode.
- **New entries only.** Existing entries keep their mode, so the immutability check never trips.

**How the two webhooks interact.** The webhook is registered with `reinvocationPolicy: IfNeeded`, so the API server calls it again after VM operator's webhook changes the object. The result is the same in either webhook order.

```mermaid
sequenceDiagram
    autonumber
    participant G as pvCSI
    participant A as API server
    participant C as CSI webhook
    participant V as VM operator mutating webhook
    participant X as VM operator validator
    G->>A: Update VM node-b, add my-pvc-1 (v1alpha2, no diskMode)
    A->>A: Convert to v1alpha6. my-pvc-0 keeps dependent persistent. my-pvc-1 is empty.
    A->>C: Call 1
    C-->>A: Allowed, no patch (mode empty)
    A->>V: Call
    V-->>A: Patch my-pvc-1 to dependent persistent
    A->>C: Call 2, because the object changed
    C-->>A: Patch my-pvc-1 to independent persistent
    A->>X: Validate
    X-->>A: Allowed (new entry)
    A->>A: Store. my-pvc-1 is independent persistent.
```

1. pvCSI adds `my-pvc-1` to node VM `node-b`, with no mode.
2. The API server converts the request to `v1alpha6`. The existing `my-pvc-0` keeps its mode. `my-pvc-1` has none.
3. The API server calls the CSI webhook.
4. The mode is empty, so CSI changes nothing.
5. The API server calls VM operator's webhook.
6. VM operator fills in its default, dependent persistent.
7. The object changed, so the API server calls the CSI webhook again.
8. All six conditions hold, so CSI changes the mode to independent persistent.
9. VM operator's validator checks the object.
10. It allows it: a new entry may have any user-settable mode.
11. The API server stores `my-pvc-1` as independent persistent.

**Fails safe.** The webhook uses `failurePolicy: Ignore`. Any failure leaves the volume dependent persistent, which still gets the `vks-node` flag, so snapshots stay allowed. `matchConditions` filter on the VKS labels and the pvCSI caller, so VM Service VM updates never reach the webhook.

**Agreement with VM operator.** No VM operator code changes, but the design relies on its behaviour: it defaults empty modes in its webhook, keeps `diskMode` user-settable on new entries, and keeps serving `v1alpha6`. CSI tests guard these.

### 8.3 Alternative: a VKS default in VM operator

VM operator could pick `IndependentPersistent` instead of `Persistent` in its own default for new volumes on VKS-labelled VMs. This is the cleanest long-term owner, and it also covers volumes created with the VM, such as CAPV node data disks. It needs VM operator to accept VKS-specific policy. Both can run at once, so CSI can hand over later.

### 8.4 How PVCs move: node replacement

PVCs move to independent persistent only when they are attached again, for example when a cluster update replaces their node:

```mermaid
sequenceDiagram
    autonumber
    participant G as pvCSI in the guest cluster
    participant W as VM operator webhook
    participant CW as CSI VM webhook
    participant B as VM operator volumebatch controller
    participant C as CSI batch attach controller
    participant P as PVC my-pvc-1
    participant N as CNS
    Note over G,N: Node A has my-pvc-1 as usedby-vm-uuid-a: dependent_persistent,vks-node. Snapshots are allowed.
    G->>W: Patch VM A to remove my-pvc-1, node A is drained
    B->>C: Remove my-pvc-1 from batch spec of VM A
    C->>N: Detach from VM A
    C->>P: Remove usedby-vm-uuid-a, under VolumeLock
    G->>W: Patch VM B to add my-pvc-1 with no diskMode
    W->>W: Empty mode, so set dependent persistent
    W->>CW: Object changed, CSI webhook called again
    CW->>CW: VKS node, pvCSI caller, new entry, dependent persistent, so set independent persistent
    B->>C: Add my-pvc-1 to batch spec of VM B as independent_persistent
    C->>P: PATCH usedby-vm-uuid-b: independent_persistent, conditional on resourceVersion
    C->>N: Attach to VM B
    N-->>C: Attached
    Note over G,N: Same disk, data, snapshots and clone ancestry. Snapshots are allowed while attached.
```

1. The node is drained, and pvCSI removes `my-pvc-1` from VM A.
2. VM operator removes it from VM A's batch spec.
3. The batch attach controller detaches the disk.
4. It removes VM A's key, and the `vks-node` flag with it.
5. pvCSI adds `my-pvc-1` to the replacement VM B, with no mode.
6. VM operator's webhook fills in dependent persistent.
7. The API server calls the CSI webhook again.
8. All conditions hold, so CSI sets independent persistent.
9. VM operator adds `my-pvc-1` to VM B's batch spec as `independent_persistent`.
10. The batch attach controller writes VM B's key. An independent attach does not wait for snapshot markers and needs no VM read.
11. It attaches the disk.
12. CNS confirms.

### 8.5 Limits of the migration

- Idle PVCs, and nodes that are never replaced, stay dependent persistent. They keep online snapshots through the `vks-node` flag. They are reported as pending, and users cannot force the move.
- Disks with snapshots or linked clones sit on a chain of delta disks. A spike must confirm that vSphere attaches them as independent persistent.

## 9. Rollout

- **Needs batch attach.** The feature counts as on only when `SharedDiskFss` is also on: the `CnsNodeVMBatchAttachment` CRD, and with it the attach-state indexes and the refusal of new legacy attaches, exist only then.
- **One feature state, on by default:** `attached-volume-snapshot-protection` turns on both snapshot protection and the VKS mode policy with the Supervisor upgrade.
- **Release note:** VM Service VM disks lose online snapshots unless the user detaches the disk or picks an independent mode. VKS node PVCs keep them.

## 10. Limits

- **A stuck snapshot blocks dependent attaches of that disk to VMs that are not VKS nodes** until the snapshot reaches a final result. Attaching is never risked.
- **A PVC attached through a legacy CR to a VM that is not a VKS node cannot be snapshotted** until it is detached and attached again, which goes through batch attach.
- **Split leaders during a rolling upgrade** (two Supervisor CSI versions both acting as leader) is documented, not handled.
- **Unsupported, not covered:** force-deleting an attachment CR while its VM runs, and attaching a disk to a Supervisor VM from the vCenter UI.
- **The annotations are not protected.** With no blocking webhook, a user who can update a PVC can remove a `usedby` key, or add `vks-node` or `attach-state-synced`, and get a snapshot through. The effect stays within the user's own namespace. Editing these annotations is unsupported.
- **Removing the CAPI labels from a VKS node VM** leaves `vks-node` on its keys, while vm-operator would then allow VM snapshots of it. CAPV and CAPW manage these labels; changing them by hand is unsupported.
- **The attached mode can be unknown to the backfill.** When the VM is not found, or its status has no entry or no `diskMode` for the volume (vm-operator has not read the disk yet, or an older vm-operator does not fill it in), the backfill writes the spec mode. If the spec is ahead of the disk at that moment, a snapshot can be admitted while the disk is still attached as dependent. The window ends when the batch controller detaches and attaches the disk again. It applies only to PVCs that the backfill resolves, not to the steady state.
- **The VM status can lag behind the disk.** If the status still shows the earlier mode after the disk was attached again, the backfill writes the stricter earlier mode, and snapshots stay blocked until the next detach and attach. This only blocks too much, never too little. It happens only when the backfill resolves the PVC before the new attach writes its own key.
- **A batch CR and a legacy CR that name the same PVC for the same VM:** the batch CR wins and the legacy key is dropped (section 5.3). If the batch spec says independent while the legacy attachment is still on the VM as dependent persistent, a snapshot can be admitted. The backfill does not combine the two modes.
- **A retry after the marker is removed is checked again.** If the result of a finished snapshot is lost after its marker is removed (section 7), the retry has no marker and runs step 3 again. If a VM attached the disk in a dependent mode in between, the retry is rejected with `FailedPrecondition`, and it succeeds once the disk is detached. It never snapshots the attached disk. Without FCD transaction support, for example when vCenter falls back to the API without an ID because the hosts are not upgraded yet, the limit check also counts the existing snapshot, as it did before this feature.
- **Changing the mode of an attached disk** goes through detach and attach. The batch controller detaches the disk, which removes `usedby-vm`, and the new attach writes the new value, with or without the flag, before `CnsAttach`.

## 11. Open items

- Confirm that the shipped external-snapshotter honours the `volumesnapshot-being-created` contract.
- Confirm the mode CNS uses when `CnsAttach` gets no disk mode. If it is always independent persistent, the backfill writes `independent_persistent` for legacy attachments, and the limit on snapshotting them goes away.
- The annotation patches add PVC writes. Several syncer paths update PVCs with `Update()` and can cause 409 conflicts. The bounded retries cover this, but those writers should move to patches.
- A spike on attaching disks with snapshots as independent persistent (8.5).
- Quota reserved by the quota webhook for a snapshot that CSI then rejects.
