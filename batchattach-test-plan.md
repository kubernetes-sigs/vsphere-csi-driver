# Test plan: CnsNodeVMBatchAttachment per-volume handling (branch `topic/skogta/ba-pvc-ignore-notfound`)

## 1. What changed and what must not regress

The PR changes how the batch attach controller (Supervisor CSI syncer) picks disks to attach and detach:

| ID | Change |
|----|--------|
| C1 | One PVC or disk that cannot be resolved no longer blocks the reconcile of the others. Its error goes into `Ready` and the instance requeues. |
| C2 | An attached spec PVC whose volumeID cannot be resolved keeps `Attached=True`. The cache-miss text ("failed to find volumeID for PVC") goes first in `Ready` and is also written per volume. VM Operator's import flow waits for this text. |
| C3 | Attached disk, not in spec, PVC NotFound: the disk is detached and the PVC cleaned up. PVC recreated with the same name (bound to another volume): the old disk is detached, and the new PVC is not touched. |
| C4 | Detaches are keyed by volumeID, so two disks with the same PVC name are both detached. Detach errors go to the entry of that volume. Errors name the PVC and the volumeID. A failed detach skips the attach only of the same volume. |
| C5 | Unmapped disks (attached FCDs that the volumeID-to-PVC cache does not know) are handled through this instance's status entries. They are classified as wait, detach or orphan by the PV `claimRef`, and by the PVC when there is no PV. Each stale entry is classified on its own; a disk is detached only if none of its entries says wait or orphan. An unmapped disk with more than one PV (one FCD, several PV objects for its volume handle) is never detached; this is not about C4's several disks with one PVC name. A waiting disk holds back only an attach of that disk or into its slot, not of another disk with the same PVC name. |
| C6 | On CR deletion, unmapped disks are detached if they belong to the instance. The PV `claimRef` is checked first. Without a PV, a status entry or a spec PVC counts. An unmapped disk with more than one PV is not detached. If the PV lookup fails, that disk is left attached, the other disks are still detached, and the finalizer is kept until the lookup works or the VM is gone. |
| C7 | Cleanup of stale status entries (entry name not in spec for that PVC, and its disk is not being detached, not unresolved, and not attached-but-unmapped). (1) Only the stale entries are deleted, by name, not every entry of the PVC name, so a `:detaching` entry of a still-attached disk with the same PVC name is kept. (2) Deleting a stale entry normally also removes this VM's used-by annotation and the finalizer from its PVC; that is skipped while the PVC still owns a disk on the VM: another of its entries waits on an unmapped disk, or its disk is being detached with cleanup in this reconcile (that detach removes the finalizer only after it succeeds). (3) An attached unmapped disk is classified (wait, detach or orphan) before the "PVC is in spec" check, so its entry is not silently dropped when the PVC name is in spec for another disk (before, the disk was left attached with no entry while the CR was Ready). Tests: N21 (1), N23 (2), N22 (3). |
| C8 | Disks of PVCs in another namespace are never detached on a normal reconcile. |
| C9 | A status entry is never overwritten for another disk: an entry with another `CnsVolumeID` (for example the old disk of a recreated PVC with the same name) is moved to `<name>:detaching`, and a detach removes only the entries of its own disk. An entry without a `CnsVolumeID` that is a spec entry of the PVC (e.g. of a recreated PVC, not attached yet) is never renamed, given an error, or removed because of an old disk with that PVC name. |
| C10 | A backing change (disk still in spec) keeps the PVC's used-by annotation and finalizer through the detach and the attach again. |
| C11 | When the PVC of an attached disk cannot be read, nothing is renamed. The error goes only on the entry of that disk (by volumeID). Another disk with the same PVC name is untouched, and a still-attached disk keeps Attached=True. If several disks with the same PVC name fail, each entry gets its own error, and `Ready` names all of them. |
| C12 | An attach is skipped while a disk whose detach failed is the same volume or is still in the target slot (controller and unit). The spec entry says which disk is in the way. |

Flows that must keep working as before: attach and detach, power-on with volumes, backing changes, shared disks, terminal detach faults (VM snapshot), VM deletion, the legacy CnsNodeVmAttachment guard, CnsRegisterVolume and CnsUnregisterVolume, VM import and rollback (mobility operator), VKS guest volumes, and upgrade from the previous build.

## 2. Setup

- Testbed: Supervisor with capability `supports_shared_disks_with_VM_service_VMs` enabled (the batch controller is gated by it), VM image library, test namespace (for example `batchattach-test`).
- On the CPVM, start every session with `source /etc/profile.d/kubectl_alias.sh; confirm_and_kubectl_sudo <<< y`.
- Builds: `OLD` = current master or the release build; `NEW` = this branch.
- Before every manual run: `go test -count=1 -race ./pkg/syncer/cnsoperator/controller/cnsnodevmbatchattachment/` passes.

### Tools used in the steps

| Need | How |
|------|-----|
| Stop VM Operator from rewriting the batch spec | Annotate the VM `vmoperator.vmware.com/paused=true`, edit the CnsNodeVMBatchAttachment spec directly, remove the annotation afterwards (VM Op restores the spec). |
| Terminal detach fault | Take a `VirtualMachineSnapshot` (`spec.vmName`, wait for `VirtualMachineSnapshotReady`) **before** pausing, then remove the PVC from the VM spec. CNS fails with `removeDiskAfterVMSnapshot`. |
| Cold CSI cache | Restart the syncer: `kubectl -n vmware-system-csi delete pod -l app=vsphere-csi-controller`. To hold a state across the restart, pause the VM first. |
| Released PV with the disk still attached | Pause the VM, `kubectl patch pvc <p> --type=json -p '[{"op":"remove","path":"/metadata/finalizers"}]'`, delete the PVC. With reclaim policy Retain, the PV stays Released; with Delete it goes Failed (CNS refuses to delete an attached disk). |
| Disk with no PV | Same as above, then remove the PV finalizers and delete the PV. |
| Disk attached out of band | Attach an FCD to the VM in vCenter (pyVmomi `ReconfigVM_Task`, or `govc vm.disk.attach`). |
| What to look at after each step | `kubectl get cnsnodevmbatchattachment <vm> -o yaml` (spec, `status.volumes` names, `CnsVolumeID`, conditions, `Ready`), `kubectl get pvc <p> -o yaml` (finalizer `cns.vmware.com/pvc-protection`, annotation `cns.vmware.com/usedby-vm-<uuid>`), the VM's disks in vCenter, `kubectl get vm <vm> -o yaml` (`status.volumes`), syncer logs. |

"Ready" below means the batch CR condition `Ready=True` and VM Operator `status.volumes` all attached.

## P0: must run

These are the tests that matter most: the main fix, every path that can detach a disk it should not, the VM import handshake, and upgrade. They are marked **P0** in their tables. Run them first; a P0 failure blocks the merge. Run the rest as time allows.

| ID | Why it is P0 |
|----|--------------|
| R1 | basic attach |
| R3 | hot add and remove |
| R4 | power-on gating |
| R5 | backing change protection (C10) |
| R7 | terminal detach fault |
| R9 | VM deletion |
| R10 | deletion with a failing detach |
| R11 | legacy disk never detached |
| R15 | restart must not cause any change |
| R18 | VM CR deleted with the vSphere VM kept: only our detach removes the disks |
| I1 | import handshake text |
| I2 | import plus restart (unmapped, in spec) |
| I4 | import rollback, no re-registration |
| N1 | core fix: one bad PVC does not block others |
| N2 | attached unresolvable PVC keeps Attached=True |
| N4 | deleted PVC detached |
| N5 | recreated PVC untouched |
| N9 | cold cache must wait, not detach |
| N10 | unmapped detach of a deleted PVC |
| N12 | another namespace's disk never detached |
| N16 | out-of-band FCD ignored |
| N18 | deletion does not detach another namespace's disk |
| N22 | gap 1: no silent entry drop |
| N24 | recreated PVC, status entries kept apart |
| N25 | N24 completes cleanly |
| N29 | PVC read error touches only its disk |
| N33 | no attach into an occupied slot |
| N42 | deletion with PV lookup failure |
| U1 | upgrade changes nothing |
| U2 | old :detaching entries recognized |
| U4 | legacy plus batch after upgrade |
| U6 | import across upgrade |
| K1 | VKS attach |
| K2 | VKS pod move |
| K4 | VKS node scale down (deletion path) |
| K5 | VKS rolling node replacement |

## 3. Regression tests (existing flows)

Run on `NEW`. Where a result differs from `OLD`, it must be one of the changes in section 1.

| ID | Scenario | Steps | Expected |
|----|----------|-------|----------|
| R1 **P0** | Attach, single volume | Create a VM with one PVC. | Disk attached, entry `Attached=True` with `CnsVolumeID` and diskUUID, PVC has finalizer and used-by annotation, Ready. |
| R2 | Attach, several volumes at once | VM with 4 PVCs on different SCSI units. | All attached in one reconcile, all entries correct. |
| R3 **P0** | Hot add / hot remove | Add a PVC to a running VM, then remove another. | Added disk attached. Removed disk detached, its entry removed, PVC finalizer and annotation removed. No `:detaching` entry left. |
| R4 **P0** | Power-on with volumes | Create the VM powered off with 2 PVCs, power on. | Power-on waits for attach, then succeeds. |
| R5 **P0** | Backing change | Pause the VM, change `unitNumber` of a PVC in the batch spec, unpause. Run a PVC watch (`kubectl get pvc <p> -w -o json`) during the change. | Disk detached and attached again at the new unit. Status entry follows. The watch never shows the used-by annotation or the `pvc-protection` finalizer removed, not even briefly (C10). On `OLD` both disappear for a moment. |
| R6 | Re-point a volume name to another PVC | Change spec volume `disk-1` from `pvc-a` to `pvc-b` (pause trick). | `pvc-a` detached (its entry renamed `disk-1:detaching`, then removed), `pvc-b` attached as `disk-1`. Note: the duplicate `:detaching` name case is a known issue deferred to a separate PR. |
| R7 **P0** | Terminal detach fault | Take a VM snapshot, remove a PVC from the VM spec. | Entry `disk-x:detaching` with `Detached=False`, reason `DetachFailedTerminal`, a terminal event. No hot loop. Other volumes keep working. Delete the snapshot: the detach completes. |
| R8 | Shared disk (RWX block, multi-writer) on 2 VMs | Attach the same PVC to VM-A and VM-B, detach from VM-A. | PVC keeps the finalizer and VM-B's annotation, and loses only VM-A's annotation. |
| R9 **P0** | VM deletion | Delete a VM with 3 attached PVCs. | All disks detached, all PVCs lose this VM's annotation and (if unused) the finalizer, CR finalizer removed, CR gone. |
| R10 **P0** | VM deletion with a failing detach | VM snapshot plus VM delete. | CR stays with the error, finalizer kept, until the snapshot is removed; then deletion completes. |
| R11 **P0** | Legacy-attached disk is left alone | Turn SharedDisk FSS off, attach PVC `legacy` with a CnsNodeVmAttachment, turn the FSS on, create the batch CR for the same VM without `legacy` in spec. | `legacy` stays attached (no used-by annotation and has the finalizer, so the legacy guard skips it). Its finalizer stays. |
| R12 | PVC in another namespace | Attach an FCD whose PVC is in namespace `ns-b` to a VM in `ns-a` (out of band). | Not detached on normal reconciles. Log says it is in another namespace. |
| R13 | Static volume (CnsRegisterVolume) | Register an FCD, attach its PVC to a VM, then detach. | Same as R1 and R3. |
| R14 | CnsUnregisterVolume of a detached volume | Detach a PVC, then unregister it. | Unregister succeeds, nothing re-registered, batch CR unaffected. |
| R15 **P0** | Syncer restart during normal operation | Restart the syncer while 3 VMs have attached volumes. | After restart, no detach, no attach, no status change, no finalizer change. Ready stays. |
| R16 | Online volume expansion | Expand an attached PVC. | Expansion works, batch CR unaffected. |
| R17 | vMotion | Migrate a VM with attached disks. | Batch CR unaffected, no detach. |
| R18 **P0** | VM CR deleted but vSphere VM kept | Add the privileged annotation `vmoperator.vmware.com.protected/skip-delete-platform-resource` to a VM with 3 attached PVCs plus one unmapped disk of ours (N17 setup: PV Released, `claimRef` in our namespace). Delete the VM CR. | VM Operator only cleans up its own state; the vSphere VM keeps running. All our disks, including the unmapped one, are detached from it (check in vCenter). PVCs lose this VM's annotation and finalizer. Batch CR gone, no stuck finalizer. This is the case where only our detach removes the disks. |

## 4. VM import (mobility operator plus VM Operator)

| ID | Scenario | Steps | Expected |
|----|----------|-------|----------|
| I1 **P0** | Import, happy path | Import a vSphere VM with 3 classic disks. | VM Op creates PVCs (no PV) and adds them to the batch spec. Batch CR shows "failed to find volumeID for PVC" in `Ready` and per volume. VM Op then creates CnsRegisterVolumes, PVs bind, `Ready=True`, and no disk is ever detached in vCenter. Check that the imported VM is not blocked at power-on during the handshake. |
| I2 **P0** | Import with a syncer restart in phase 2 | Restart the syncer after the CnsRegisterVolumes are created but before the PVs are Bound. | Disks stay attached (unmapped, entry in spec). Import completes. |
| I3 | Import of many disks (8 or more) | Import a VM with many disks. | Disks resolve one by one; the PR attaches each as soon as it resolves (C1). No disk detached. Final state Ready. |
| I4 **P0** | Import rollback | Start an import, cancel it during phase 2. | Mobility: CnsRegisterVolumes deleted, CnsUnregisterVolume (`ForceUnregister`, `RetainFCD:false`) per PVC, then the VM CR deleted. Batch CR: no detach of the disks while unregistering (PVCs are unresolved spec PVCs, entries kept `Attached=True`). The disks lose their VDiskId, so the deletion path does not see them. Batch CR deleted, no stuck finalizer, no CNS volume re-registered (check CNS UI or `QueryVolume` for orphan `pvc-<id>` volumes). |
| I5 | Import rollback with a syncer restart | Same as I4, restart the syncer after unregister. | Same as I4. |
| I6 | Import, then normal ops | After I1, hot-remove one imported PVC, delete the VM. | Same as R3 and R9. |

## 5. New behavior tests (one per change)

### C1/C2: per-volume errors

| ID | Steps | Expected |
|----|-------|----------|
| N1 **P0** | VM with `pvc-ok` and `pvc-pending` (WaitForFirstConsumer, or a PVC with no PV). | `pvc-ok` is attached. `pvc-pending` has a per-volume error with the cache-miss text. `Ready=False` with that text first. Requeues. On `OLD`, nothing was attached. |
| N2 **P0** | VM with 2 attached PVCs; make `pvc-b` unresolvable (restart the syncer while the PV of `pvc-b` is not Bound, for example in the middle of I2). | `pvc-b` keeps `Attached=True`, its disk stays attached, error in `Ready`. VM Op does not block power-on. `pvc-a` unaffected. |
| N3 | VM with an unresolvable spec PVC and a removed PVC that must be detached. | The removed PVC is still detached in the same reconcile. |

### C3: PVC deleted or recreated

| ID | Steps | Expected |
|----|-------|----------|
| N4 **P0** | Attached `data` on a paused VM; strip the PVC finalizer, delete the PVC (Delete policy), remove `data` from the batch spec, unpause. Run once quickly (cache still Bound) and once after a syncer restart (PV Released or Failed). | Disk detached. Entry removed. No error left. |
| N5 **P0** | As N4, then recreate PVC `data` (new volume) before unpausing. | The old disk is detached. The new `data` PVC is untouched (no annotation or finalizer change). |
| N6 | As N5, but the new `data` PVC is in spec and gets attached. | Old disk detached, new disk attached, both in one or two reconciles, entries correct (`disk-1:detaching` for the old one until its detach completes). |

### C4: two disks with the same PVC name

| ID | Steps | Expected |
|----|-------|----------|
| N7 | Make 2 disks of PVC name `data` attached at once (N6 with the old detach blocked by a VM snapshot), then remove `data` from spec. | Both disks detached when the snapshot is removed. Each failure, while blocked, goes on the entry of its own volume. The error names `data (<volumeID>)`. |
| N8 | N6 with the old detach blocked by a snapshot. | The new `data` disk is still attached (attach skipped only for the same volume). |

Rerun N6, N11, N14 and N22 the plain way, without restoring status entries by hand. An earlier run lost the old disk's entry and left the disk attached while the CR was Ready (fixed by C9). For each, check in vCenter that the old disk is really detached at the end, not only that the CR is Ready.

### C5: unmapped disks on a normal reconcile

Set up each case on a paused VM with an entry for the disk, then restart the syncer so the cache is cold, then unpause.

| ID | PV | PVC `data` | Expected |
|----|----|------------|----------|
| N9 **P0** | Bound to `data` (cache only behind) | exists, same UID | wait: entry kept, PVC keeps finalizer, error in `Ready`, requeue; resolves once the cache fills. No detach. |
| N10 **P0** | Released, `claimRef` = `data` | NotFound | detach (PVC not touched). |
| N11 | Released, `claimRef` = `data` | recreated (other UID) | detach, new PVC untouched. |
| N12 **P0** | `claimRef` in another namespace, or none | any | orphan: entry `Detached=False`, error, no detach, no hot loop. |
| N13 | none (force-deleted) | NotFound | detach. |
| N14 | none | exists, bound to another existing PV | detach, PVC untouched. |
| N15 | none | exists, unbound | wait. |
| N15b | none | exists, its PV missing (Lost: delete its PV with the finalizer stripped) | detach, PVC untouched (keeps this VM's annotation and finalizer until the PVC is deleted). |
| N38 | Two PVs for the disk: Released `pvc-<uid>` with `claimRef` = `data`, plus a static PV made by CnsRegisterVolume by volumeID in another namespace | NotFound | orphan: entry `Detached=False`, error lists both PV names, no detach. Same when both PVs claim `data`. |
| N39 | Two stale entries for the same disk: `disk-a` (`data-a`) and `disk-b` (`data-b`); PV Released, `claimRef` = `data-a` (on the paused VM, add `disk-b` with `data-b` and the disk's volumeID to `status.volumes` by hand) | `data-a` NotFound | no detach (`disk-b` says orphan). `disk-b` gets its own error naming `disk-b` and `data-b`. Repeat with the entries in the other order (edit status). |
| N16 **P0** | (no entry for the disk) out-of-band FCD attached to the VM | n/a | ignored: no detach, no error, no requeue. |

| ID | Steps | Expected |
|----|-------|----------|
| N40 | N9 setup (vol-old waits for the cache), plus a recreated `data` (vol-new) in spec at another unit, not attached yet. | vol-new is attached at once; only vol-old waits. |
| N41 | As N40, but vol-new is in vol-old's slot. | Attach of vol-new skipped while vol-old is there, with the "still in its slot" message. Attached once vol-old resolves and is detached. |

### C6: deletion path

| ID | Steps | Expected |
|----|-------|----------|
| N17 | Delete the VM while one disk is unmapped, PV Released with `claimRef` in our namespace. | Detached. CR deleted. |
| N18 **P0** | Delete the VM while an out-of-band FCD (PV `claimRef` in another namespace) is attached, with an old entry of ours for it. | Not detached (`claimRef` first). CR deletion completes once the VM is gone. The disk is still attached when vCenter deletes the VM, so it survives only if its `keepAfterDeleteVm` flag is set: check the FCD still exists afterwards (normal CNS volume: it must). Variant N18b: the `ns-b` PVC has a VirtualMachine ownerRef (the syncer clears `keepAfterDeleteVm` for those); record whether the FCD is deleted with our VM. Same as `OLD`, which never detached unmapped disks; a known gap, not a regression. |
| N19 | Delete the VM with an unmapped disk that has no PV but has our entry. | Detached. |
| N20 | Delete the VM with an unmapped disk, no PV, no entry. | Not detached; warning in the log. |
| N42 **P0** | N17 setup, with the syncer's PV `list` denied (edit its ClusterRole, then restart the syncer). Delete the VM. | The unmapped disk is not detached; the other disks are. CR keeps its finalizer with the lookup error, retries. Once VM Operator deletes the VM in vCenter, the CR is deleted. Repeat with the role restored before the VM is gone: the disk is detached, then the CR deleted. |
| N43 | Delete the VM while an unmapped disk has two PVs (N38 setup). | Not detached; warning lists both PVs. CR deletion completes once the VM is gone. |

### C7: stale entries and finalizers

| ID | Steps | Expected |
|----|-------|----------|
| N21 | `data` has entries `disk-1:detaching` (old disk, unmapped, attached) and `disk-1` (stale, disk gone); `data` not in spec. | `disk-1` removed. `disk-1:detaching` kept. `data` keeps finalizer and annotation. |
| N22 **P0** | `data` in spec as `disk-2`, entry `disk-1:detaching` for an old unmapped attached disk. | Entry kept and classified (not silently removed). |
| N23 | `data` being detached in this reconcile plus a stale entry of `data`. | Stale entry removed. Finalizer removed only after the detach succeeds. |

### C9: status entries of other disks are kept

| ID | Steps | Expected |
|----|-------|----------|
| N24 **P0** | `data` (vol-old) attached as `disk-1`. Block its detach (VM snapshot), delete `data` with its finalizer stripped, recreate `data` (vol-new); spec still has `disk-1` -> `data`. | The old entry becomes `disk-1:detaching` with `CnsVolumeID` vol-old; `disk-1` is a new entry for vol-new. VM Operator shows `disk-1` (not attached yet) and `disk-1:detaching`. `disk-1` never shows vol-new as Attached=True before it is really attached. |
| N25 **P0** | As N24, then remove the snapshot. | vol-old detached, `disk-1:detaching` removed, vol-new attached as `disk-1`. In vCenter only vol-new is on the VM. |
| N26 | Two disks with PVC name `data` on the VM (from N24); detach vol-new by removing `data` from spec while vol-old is still blocked. | After vol-new's detach, only its entry is removed. `disk-1:detaching` of vol-old stays until vol-old is detached. |
| N44 | vol-old of a deleted `data` attached as `disk-1`, detach blocked (snapshot). Recreate `data` and put it in spec as `disk-2` before it is bound, so `disk-2` gets "failed to find volumeID for PVC data". Then let `data` bind. | `disk-2` is never renamed to `disk-2:detaching` and never gets vol-old's detach error. vol-old has its own `:detaching` entry with its volumeID and error. VM Operator shows `disk-2` (attaching, then attached) plus vol-old's detaching entry. |

### C10: backing change keeps protection

| ID | Steps | Expected |
|----|-------|----------|
| N27 | R5 with the PVC watch. | Annotation and finalizer present in every event of the watch. |
| N28 | R5 while the detach is blocked (VM snapshot). | Disk stays at the old unit, entry keeps `CnsVolumeID`, error says the volume is not attached yet with its new backing. Protection kept. After the snapshot is removed, the disk moves to the new unit. |

### C11: PVC cannot be read

How to make the PVC read fail: deny `get` on `persistentvolumeclaims` for the syncer's service account for a short time (edit its ClusterRole on the CPVM, then restore it), and restart the syncer so its informer cache is cold. Restore the role after each test.

| ID | Steps | Expected |
|----|-------|----------|
| N29 **P0** | `data` (vol-new) attached as `disk-1`; vol-old of an earlier `data` still attached, with no entry. Make the read of `data` fail. | `disk-1` keeps vol-new and Attached=True, no error on it. No entry is added for vol-old. Error in `Ready`, instance requeues. VM Operator still shows `disk-1` attached. |
| N30 | As N29, but vol-old has its own `disk-1:detaching` entry. | That entry keeps its name and gets the error (Detached=False). `disk-1` untouched. |
| N31 | Backing change of `data` (R5) while the read of `data` fails. | The entry stays `disk-1` (not renamed), Attached=True plus the detach error. VM Operator shows it attached with an error; power-on is not blocked. After the role is restored, the backing change completes. |
| N32 | `pvc-x` removed from spec while its read fails. | Entry `disk-x` keeps its name and gets the error. VM Operator shows it as `disk-x:detaching` (it adds the suffix). Detached once the role is restored. |
| N45 | Two disks with PVC name `data` (from N24), `data` removed from spec, read of `data` fails. | Each entry's error names its own volume (vol-old on vol-old's entry, vol-new on vol-new's). `Ready` names both. |

### C12: attach into a slot that is still in use

| ID | Steps | Expected |
|----|-------|----------|
| N33 **P0** | N24 setup (vol-old in `disk-1`'s slot, detach blocked). | No BatchAttach of vol-new is sent while vol-old is there (check the syncer log for "Skipping attach of volume vol-new"; no slot-in-use fault from vCenter). `disk-1` says: "volume vol-new of PVC data is not attached yet, as volume vol-old, which is still in its slot, could not be detached". |
| N34 | Re-point `disk-1` from `pvc-a` to `pvc-b` (same unit) while `pvc-a`'s detach is blocked. | Attach of `pvc-b` skipped with the same message naming `pvc-a`'s volume. After the block is removed, `pvc-a` is detached and `pvc-b` attached. |
| N35 | N24 but the recreated `data` is in spec at another unit. | vol-new is attached at once; vol-old keeps its own error until it is detached. |
| N36 | N29 setup, with vol-old in the slot of `disk-1` and vol-new not attached yet. | Attach skipped with the "still in its slot" message. |
| N37 | A different PVC is to be attached into the slot of a disk whose PVC read fails. | Expected behavior: the attach is not skipped by us (the slot check only looks at disks of the same PVC name). vCenter rejects the attach, its fault is on the spec entry, and it is retried until the read works and the old disk is detached. Record what VM Operator shows. |

## 6. Upgrade tests (OLD to NEW)

For each test: create the state on `OLD`, record the CR yaml, PVC yaml and vCenter disks, upgrade the CSI driver to `NEW`, wait 2 resyncs, and compare.

| ID | State before upgrade | Expected after upgrade |
|----|----------------------|------------------------|
| U1 **P0** | 5 VMs with attached volumes, Ready. | No change at all (no detach, no attach, no status rewrite, no finalizer or annotation change). |
| U2 **P0** | A stuck detach (VM snapshot) with a `:detaching` entry written by `OLD`. | Entry recognized: still `DetachFailedTerminal`. After the snapshot is removed, the detach completes and the entry and PVC protection are cleaned up. |
| U3 | A VM on `OLD` blocked by one unresolvable PVC (N1 setup). | After upgrade, the other PVCs are attached. |
| U4 **P0** | Legacy CnsNodeVmAttachment disk plus batch disks on the same VM. | Legacy disk untouched; batch disks unchanged. |
| U5 | Entries written by `OLD` that have no `CnsVolumeID` (if any exist on old builds). | Handled: detaches by PVC name still work; failures recorded on that entry. |
| U6 **P0** | Import in progress (phase 1 done, PVCs in spec, no PVs) during the upgrade. | Import completes after the upgrade. |
| U7 | Rolling upgrade: syncer leader moves while reconciles are in flight. | No duplicate attach or detach, no lost status. |
| U9 | Supervisor upgrade with the FSS or capability turned on as part of it. | Volumes attached before stay attached; new attaches go through batch. |

## 7. VKS tests

VKS node VMs are VM Operator VMs; pvCSI in the guest asks the Supervisor to attach Supervisor PVCs to the node VMs, which goes through the batch CR of each node VM.

| ID | Scenario | Steps | Expected |
|----|----------|-------|----------|
| K1 **P0** | Pod with a PVC | Create a StatefulSet with 3 replicas, each with a PVC. | Volumes attached to the right node VMs, pods Running, batch CRs Ready. |
| K2 **P0** | Pod moves to another node | Cordon and delete a pod so it lands on another node. | Detached from the old node VM, attached to the new one. No stale entry, PVC protection moves with it. |
| K3 | Node drain | Drain a worker with 3 attached volumes. | All detached from that node, attached on the others. |
| K4 **P0** | Scale down | Scale the node pool down while volumes are attached. | Node VM deleted, batch CR deletion path detaches all disks, CR gone, volumes re-attach elsewhere. |
| K5 **P0** | Rolling node replacement (TKR or VKS upgrade) | Upgrade the VKS cluster version. | Each node replaced; volumes follow pods; no volume left attached to a deleted node, no stuck CR. |
| K6 | Guest PVC delete while attached | Delete the pod and its PVC together. | Supervisor PVC deleted after detach; nothing left attached. |
| K7 | Supervisor syncer restart during attach | Restart the Supervisor syncer while a StatefulSet scales up. | All pods Running; no wrong detach. |
| K8 | pvCSI restart | Restart the guest pvCSI controller during K2. | Same as K2. |
| K9 | Static provisioning in the guest | Use a pre-existing Supervisor PVC as a guest static PV. | Attach and detach as K1 and K2. |
| K10 | Guest volume snapshot and restore | Snapshot a guest PVC, restore it, attach the restored PVC. | Works; batch CR as K1. |
| K12 | Guest cluster deletion | Delete the VKS cluster with attached volumes. | All node VMs deleted; batch CRs deleted; no orphan entries or finalizers on Supervisor PVCs (other than retained volumes). |

## 8. Exit criteria

- Unit tests pass with `-race`.
- All R, I, K tests behave as on `OLD`, except where section 1 says otherwise.
- All P0 tests pass. All N and U tests give the expected result.
- No CnsNodeVMBatchAttachment stuck with a finalizer after its VM is gone, no PVC left with a `usedby-vm-<uuid>` annotation for a deleted VM (except the documented crash window), no disk detached that was legacy-attached or in another namespace.
- No orphan CNS volumes (`pvc-<id>` with no PV) created by a detach during these tests.
- No disk left attached in vCenter without a matching status entry, while the CR says Ready (compare the VM's disks with `status.volumes` after each N test).
- No disk detached that a PV other than the entry's claims (N38, N39, N43).
- No PVC whose used-by annotation or finalizer disappears while its disk is attached or about to be attached again (PVC watch in R5, N27, N28).
