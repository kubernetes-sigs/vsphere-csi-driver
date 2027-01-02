# Test plan: batch attach reserves the PVC before the attach

Branch: `topic/skogta/ba-finalizer-reorder`

## What changed (what the tests target)
- Before CnsAttach, each PVC gets this VM's used-by annotation and the CNS finalizer in one patch ("reservation").
- A PVC that is being deleted is not reserved, not attached, and is marked AttachFailed.
- The finalizer is not removed when the attach fails.
- A volume with no per-volume result from the batch call is marked AttachFailed.
- Removal of the annotation and the finalizer is one patch.
- Every reconcile sweeps PVCs that carry this VM's annotation but are in neither spec nor status and whose disk is not
  attached. CR deletion also runs it, and a failed sweep keeps the CR finalizer.
- Review changes made after the first testbed run (build `3bbab2cc`, section A-E all passed). These are tested in G:
  - The reservation only protects the PVC and PV the attach request was built for (UID, binding and CSI volume handle
    are checked on every retry). A PVC deleted and recreated under the same name is not reserved.
  - The sweep releases a PVC only if the live PVC still has the candidate's UID and this VM's annotation.
  - On CR deletion the sweep lists PVCs from the API server (not the informer) and runs a second time after the detaches.
  - If the volume cache has no volume ID for a bound orphan PVC, the sweep falls back to the PV the PVC is bound to.
  - A sweep failure on a normal reconcile requeues with a growing backoff (Ready stays True).
  - Every submitted volume with no per-volume result is AttachFailed, even if its old entry was Attached=True. Each
    message names only its own PVC.

## Setup
- Supervisor testbed with a build of the branch. VM Service namespace with a content library. Batch attach needs
  capability `supports_shared_disks_with_VM_service_VMs`. Use a test namespace, e.g. `batchattach-test`.
- On the CPVM: `source /etc/profile.d/kubectl_alias.sh; confirm_and_kubectl_sudo <<< y`, then plain `kubectl`.
- Two VMs (VM1, VM2), powered on. Unit 0 is the boot disk; test volumes start at unit 1. Do not use SCSI unit 7.
- Several RWO PVCs (`pvc-a`, `pvc-b`, ...) and one RWX/multi-writer PVC (`pvc-shared`).

Helpers (set `NS`, `VM`):
```sh
NS=batchattach-test
UUID=$(kubectl get cnsnodevmbatchattachment $VM -n $NS -o jsonpath='{.spec.instanceUUID}')
KEY=cns.vmware.com/usedby-vm-$UUID
# PVC protection
kubectl get pvc <pvc> -n $NS -o jsonpath='{.metadata.annotations}{"\n"}{.metadata.finalizers}{"\n"}'
# Batch attachment status
kubectl get cnsnodevmbatchattachment $VM -n $NS -o yaml
# Syncer logs
kubectl logs -n vmware-system-csi deploy/vsphere-csi-controller -c vsphere-syncer --since=10m | grep -E \
  'Added annotation|Removed annotation|failed to reserve|no attach result|Removing the annotation and the finalizer|PVC is being deleted'
# Watch every write to a PVC (one MODIFIED event = one patch)
kubectl get pvc <pvc> -n $NS -w --output-watch-events -o custom-columns=RV:.metadata.resourceVersion,FIN:.metadata.finalizers,ANN:.metadata.annotations
# Kick a reconcile without changing the spec
kubectl annotate cnsnodevmbatchattachment $VM -n $NS test/kick=$(date +%s) --overwrite
```

Build under test: the working tree on top of `3bbab2cc` (not yet committed). Sections A-E were run on `3bbab2cc` and
passed (A9 and D2 skipped, D3 not run because it depends on D2). Re-run A and E1-E7 as a smoke test on the new build,
then run G.

Record for every test: CR status (Attached condition and reason per volume, Ready condition), PVC annotations and
finalizers, disks on the VM in vCenter, and the matching syncer log lines.

## A. Regression: normal flows

| # | Steps | Expected |
|---|---|---|
| A1 | Add `pvc-a` to VM1 | Attached=True. `pvc-a` has `$KEY` and `cns.vmware.com/pvc-protection`. Log: one "Added annotation ... and finalizer". The watch shows the annotation and finalizer appearing in the same event. |
| A2 | Add 10 PVCs to VM1 at once | All Attached=True and protected. Compare attach time with a master build; expect the same or faster. |
| A3 | Remove `pvc-a` from VM1 | Disk detached, entry removed, `$KEY` and finalizer removed in the **same** watch event. Log: "Removed annotation ... (finalizer removed: true)". |
| A4 | Attach `pvc-shared` to VM1 and VM2, then remove it from VM1 | VM1's key removed. VM2's key and the finalizer stay ("finalizer removed: false"). Then remove from VM2: key and finalizer removed. |
| A5 | Delete VM1 with volumes attached | Disks detached, CR deleted, all PVCs lose VM1's key; finalizer removed where no other VM uses the PVC. |
| A6 | Backing change: pause VM1 (`vmoperator.vmware.com/paused`), change a volume's unit in the CR spec, unpause | Volume detached and attached in the new slot. PVC stays protected throughout (watch shows no finalizer removal). |
| A7 | Terminal detach fault: take a VirtualMachineSnapshot of VM1, then remove a PVC from the spec | Detach fails with the terminal fault (removeDiskAfterVMSnapshot) as on master. PVC keeps key and finalizer. Delete the snapshot: detach completes and protection is removed. |
| A8 | Delete a PVC that is attached and in spec | PVC stays Terminating. Remove it from the spec: disk detached, PVC deleted. |
| A9 | Upgrade: attach volumes with a master build, then upgrade to the branch build | No detach/attach. PVCs keep key and finalizer. No sweep log for them. |

## B. A PVC being deleted is not attached

| # | Steps | Expected |
|---|---|---|
| B1 | Create `pvc-b` with an extra finalizer `test.example/hold`. Delete it (it stays Terminating). Add it to VM1 | No CnsAttach for it. Entry: Attached=False, reason AttachFailed, message contains "PVC is being deleted". `pvc-b` gets no `$KEY` and no CNS finalizer. Ready=False; reconcile retries with backoff. |
| B2 | Same as B1, but add `pvc-b` together with a healthy `pvc-c` | `pvc-c` attached and protected; only `pvc-b` fails. |
| B3 | Attach `pvc-shared` to VM1 (it now has the CNS finalizer). Delete `pvc-shared` (Terminating). Add it to VM2 | VM2's attach is refused as in B1 (this is the case where the API server would have accepted the patch). VM1 stays attached. |
| B4 | Cleanup for B1/B3: remove the PVC from the spec, remove `test.example/hold` | Entry removed, PVC deleted, Ready=True. |

## C. Attach failure keeps the reservation

| # | Steps | Expected |
|---|---|---|
| C1 | Make an attach fail per volume, e.g. add a PVC whose storage policy is not compatible with the VM's datastore, or a slot that is already taken | Entry AttachFailed with the CNS error. PVC **keeps** `$KEY` and the finalizer. |
| C2 | Delete the PVC from C1 while still in spec | PVC stays Terminating (behaviour change from master). |
| C3 | Remove the volume from the spec | Stale-entry path removes the entry, `$KEY` and the finalizer; PVC from C2 is deleted. |

## D. Unknown outcome (no per-volume result)

| # | Steps | Expected |
|---|---|---|
| D1 | Prerequisite check: with `pvc-a` attached and Attached=True, set its entry to failed: `kubectl patch cnsnodevmbatchattachment $VM -n $NS --subresource=status --type=json -p '[{"op":"replace","path":"/status/volumeStatus/<i>/persistentVolumeClaim/conditions/<j>/status","value":"False"}]'`, then kick a reconcile | CnsAttach is called for the already attached disk and **succeeds**. Entry back to Attached=True, no detach. If CNS returns an error here, recovery for D2 does not work: report it. |
| D2 | Add 5 PVCs to VM1 and, while the attach task runs, restart CNS on the VC (`vmon-cli -r vsan-health`) or restart the syncer pod | If the call fails without results: every requested volume gets AttachFailed with "no attach result ...", including a volume whose old entry was Attached=True (e.g. during a backing change). Each message names only its own PVC. PVCs keep key and finalizer. Next reconcile: volumes whose disk got attached become Attached (via D1's path), the rest are attached. End state: all Attached=True. |
| D3 | Repeat D2, then remove the volumes from the spec before the retry | Attached disks are detached; disks that never attached have their entries removed. All PVCs lose key and finalizer. |

## E. Crash windows and the orphan sweep

The exact crash timing is hard to hit, so these tests create the resulting state by hand.

| # | Steps | Expected |
|---|---|---|
| E1 | Crash after the reservation, before the attach: on `pvc-d` (not in VM1's spec or status, not attached) add `$KEY` and the CNS finalizer: `kubectl patch pvc pvc-d -n $NS --type=merge -p '{"metadata":{"annotations":{"'$KEY'":""},"finalizers":["cns.vmware.com/pvc-protection"]}}'`. Kick a reconcile of VM1 | Sweep log for `pvc-d`. `$KEY` and the finalizer removed. |
| E2 | As E1, but `pvc-d` also has VM2's key | Only VM1's key removed; finalizer stays. |
| E3 | As E1, then delete VM1 (CR deletion) | CR deleted only after `pvc-d` is cleaned up. |
| E4 | As E1, with the syncer unable to patch PVCs (temporarily remove `patch` on PVCs from ClusterRole `vsphere-csi-controller-role`, restart the syncer), then delete VM1 | CR keeps its finalizer and retries; Ready=False with the sweep error. Restore RBAC: cleanup completes and the CR is deleted. On a normal reconcile (VM1 not being deleted) the same failure only logs a warning; the spec volumes are unaffected, Ready stays True, and the reconcile is requeued with a growing delay (see G8). |
| E5 | As E1, but `pvc-d` is unbound (no PV) | Sweep skips it (log: volumeID could not be found). Nothing removed. |
| E6 | Crash after the attach, before the status write: attach `pvc-e`; remove its status entry with a status patch; remove `pvc-e` from the spec; delete `pvc-e` | PVC stays Terminating until the reconcile detaches the disk, then it is deleted. |
| E7 | Real crash: add 10 PVCs and kill the syncer pod a few seconds later (repeat a few times with different delays) | After restart: spec volumes end Attached=True and protected. Remove them from the spec: no PVC keeps VM1's key or the finalizer. |

## G. Review changes (not yet run on a testbed)

Skip a test if its situation cannot be set up in a few minutes, and say so in the results.

| # | Steps | Expected |
|---|---|---|
| G1 | Recreated PVC: scale the syncer to 0. Add `pvc-g` to VM1's spec. Delete `pvc-g` and create a new one with the same name (new UID, new PV). Scale the syncer up | The request is built from the new PVC and PV, so the new disk is attached and the new PVC is protected. The old PVC's disk is never attached through the new PVC. If the PVC is replaced after the request is built, the entry is AttachFailed with "changed" and the new PVC has no `$KEY` or CNS finalizer. |
| G2 | Sweep leaves a replaced PVC alone: as E1, then delete `pvc-d` and create a new `pvc-d` (no annotation, but add another controller's finalizer `test.example/other`) before kicking VM1 | The sweep does not touch the new `pvc-d`. It keeps `test.example/other` and gets no change. Log: skipped, UID or annotation does not match. |
| G3 | Deletion lists from the API server: patch `$KEY` and the CNS finalizer onto `pvc-d` (not in VM1's spec or status), then delete VM1 within a second | The CR is deleted only after `pvc-d` is released, even if the informer had not seen the annotation yet. |
| G4 | Second sweep after detach: VM1 has an attached disk of `pvc-h` that is not in the spec or status (remove its entry with a status patch and remove it from the spec), and `pvc-h` carries `$KEY` and the finalizer. Delete VM1 | The first sweep skips `pvc-h` (disk still attached). After the detach, the second sweep releases `pvc-h` before the CR finalizer is removed. No PVC keeps `$KEY`. |
| G5 | Volume cache miss, VM has no disks: as E1 with `pvc-d` bound to a real PV, but make the syncer restart just before the reconcile (cache not warm), VM1 has no disks | `pvc-d` is released (no disk can belong to it). |
| G6 | Volume cache miss with disks on the VM: same as G5 with VM1 holding other disks | The sweep resolves `pvc-d`'s disk through its bound PV. If that disk is not on VM1, `pvc-d` is released; if it is, it is kept. |
| G7 | Unbound PVC with no disks on the VM (E5 repeated on a VM with no disks) | Behaviour change from E5: `pvc-d` is released, because no disk can belong to an unbound PVC. With disks on the VM and a `volumeName` pointing at a missing PV, it is still skipped. |
| G8 | Sweep failure requeue: remove `patch` on PVCs from the ClusterRole, put an orphan reservation on `pvc-d`, kick VM1 (not being deleted) a few times | Spec volumes stay Ready=True. The reconcile requeues after about 1s, 2s, 4s, up to the maximum backoff. After restoring RBAC the next retry releases `pvc-d` and the requeue stops. |
| G9 | No result marks every volume: during a batch attach make the CNS call fail (restart the syncer or CNS mid-task) with a volume whose entry was Attached=True in the batch (backing change) | All submitted volumes without a result are AttachFailed, including the Attached=True one, with a message naming only that PVC. The next reconcile attaches them again and they end Attached=True. |
| G10 | Reserve before attach at the CNS call: add `pvc-a` and `pvc-b` to VM1, delete `pvc-b` with an extra finalizer first (Terminating) | In the syncer log, the "Added annotation ... and finalizer" line for `pvc-a` comes before the attach call. `pvc-b` is never submitted. |

## H. Exit criteria
- All A tests behave as on master, except for the documented behaviour changes.
- B, C, D, E as expected; no PVC left with a stale key or finalizer at the end of any test.
- D1 passes (CnsAttach on an already attached disk succeeds). If not, raise it before merging: recovery from an unknown
  outcome depends on it.
- G passes, or each skipped test is listed with the reason. G1 and G10 matter most, since they check the ordering and
  the identity check the review asked for.
- No new errors in the syncer log other than the ones the tests provoke.
