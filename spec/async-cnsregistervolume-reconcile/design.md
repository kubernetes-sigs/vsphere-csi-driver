<!-- markdownlint-disable -->
# Asynchronous CnsRegisterVolume reconcile

Jira: UBMCNS-2482.

This implementation is based on upstream `6a84be7f` (PR #4402). SnapService restore must
preserve [CNAS-12485](../CNAS-12485/spec.md), especially §6.2–§6.9 and the DP contract in §9.
The async changes affect scheduling and recovery, not the source or ownership of snapshot charges.

A `CnsRegisterVolume` (CRV) asks the Supervisor to import an existing disk (by `volumeID` or
`diskURLPath`), create the PV and PVC for it, and report `status.registered=true`. One CRV is
created per disk when a VM is imported, restored or registered. VM Service (VM Operator) waits for
`status.registered=true` with no timeout: it creates the CRVs, stops the VM reconcile while any is
unregistered, and is re-run by its watch on each CRV status change. The bounded wait is wcpsvc's:
it waits 5 minutes per VM when it registers VMs recovered by SRM.

## 1. The problem

### 1.1 Workers are held while waiting

The controller runs `MaxConcurrentReconciles` workers (`WORKER_THREADS_REGISTER_VOLUME`, default
40). One worker handles one CRV start to finish inside a single `Reconcile()` call, and most of that
time is spent waiting, not working.

| Where the worker blocks | Hold time | Code |
|---|---|---|
| CNS `CreateVolume` task (`waitOnTask`) | up to 300s (`VolumeOperationTimeoutInSeconds`) | `Manager.CreateVolume` |
| PVC bound (`isPVCBound`, one API-server watch per CRV) | up to 60s | `util.go` |

```mermaid
sequenceDiagram
    participant W as Worker
    participant CNS as CNS
    participant API as API server

    W->>CNS: CreateVolume
    Note over W: blocked up to 300s
    CNS-->>W: task done
    W->>API: create PV and PVC, watch PVC
    Note over W: blocked up to 60s
    API-->>W: Bound
    W->>API: registered=true
```

### 1.2 Consequences

1. **Head-of-line blocking.** With 40 registrations in flight, the 41st waits for a worker even when
   vCenter and the API server are idle. A burst (a VM with many disks, or a restore of many VMs)
   fills every worker and everything behind it queues on CNS latency.
2. **Slow tasks shrink the pool.** A task that takes minutes, or hits the 300s timeout, holds a
   worker the whole time.
3. **Many API-server watches.** A burst opens up to 40 concurrent single-PVC watches.
4. **Restart loses the work.** The task reference lives only on the worker's stack. After a syncer
   restart every in-flight CRV re-enters the queue with no memory of its task. `DiskURLPath` CRVs
   also used a new random volume name per attempt, so a retry could not be matched to the volume an
   earlier attempt created.
5. **Not diagnosable.** Operators see only `registered=false` and a free-text `error`. "Queued",
   "CNS task running" and "waiting for bind" look identical.

Because the caller waits a bounded time for each CRV, a queue wait longer than that makes
registrations time out even though the reconcile itself takes only seconds of real work.

### 1.3 What the first async version still left in a burst

Moving the waits off the worker (section 2) removed the queue wait, but a 1000-volume SRM recovery
(500 VMs, 2 disks each) still lost 259 VMs to wcpsvc's 5-minute wait. Every CRV was validated within
51s, then waited a median 271s before its CNS create reached vCenter, while vCenter ran 0–5 creates at
a time and finished each in about 1.3s. Three things combined:

1. **The listview lock was saturated.** Every CNS task wait in the syncer -- CnsRegisterVolume
   creates, `QueryVolumeAsync`, batch attach, `UpdateVolumeMetadata` -- goes through one listview.
   `AddTask` and `RemoveTask` each held its lock across two vCenter round trips, a session check and
   `ListView.modify`, so the whole process registered and removed tasks one at a time: about 1000
   calls a minute, with the lock idle 1–4s per minute. vCenter answered each call in under 10ms.
2. **A slot was freed only when the CRV consumed its result.** A CRV waited 10–30s in the lock's line
   to learn a result vCenter already had, and kept its in-flight slot meanwhile. At 40 slots that
   held submissions to about 2 a second.
3. **Waiting CRVs polled.** About 900 CRVs retried for a slot every 5s, each re-running validation,
   vCenter lookups and the create spec, crowding the work queue that slot holders needed to finish.
   A freed slot went to whichever CRV's timer fired next, so some waited minutes.

A secondary, environment-specific effect: 276 of 1276 disk registrations were rejected by ESXi
hostd with `InvalidState` because all recovered disks shared two `ddb.uuid` values and hostd allows
one FCD operation per `ddb.uuid` per host. CSI cannot see `ddb.uuid`; it retries such failures.
Before this change those failures also left no event on the CRV (see 3.4).

Raising the cap alone would not have fixed this. The serialized lock allowed about 17.5 registrations
or removals a second for every CNS operation in the process, and each CRV takes it at least four
times (`AddTask` and `RemoveTask` for its create, and again for the post-registration
`QueryVolumeAsync`), so the lock capped the burst at about the same rate the cap did. With more CRVs
admitted, the extra `AddTask` calls would have queued past `listViewCallTimeout` (30s) on the
reconcile workers.

This change addresses the first two causes directly: registration and removal run concurrently
(3.8), and a slot is freed as soon as CNS finishes its task (2.3, 3.5). Waiting CRVs still poll every
5s; once slots turn over in seconds the wait is short (3.5).
`ErrTaskFailed` is recorded as a failure with its fault type (3.3, 3.4).

**Acceptance.** Two runs of the same 1000-volume SRM recovery:

1. The #4401 build with `MAX_INFLIGHT_CNS_TASKS_REGISTER_VOLUME=1000` and no code change, showing that
   raising the cap alone does not remove the wcpsvc timeouts.
2. This change. It passes with no wcpsvc timeouts, leaving out VMs whose disks hit hostd
   `InvalidState`; p99 time in `WaitingForTaskSlot` under 30s; and p99 time from submit to
   `CnsVolumeRegistered=True` under 60s, both read from the conditions' `lastTransitionTime`. The run
   also records how many retries `InvalidState` CRVs needed (see "CNS fault handling unchanged" in
   2.3), and the p50 and p99 of CNS CreateVolume submit-to-completion time under the burst (the
   tracker's CreateVolume latency metric). The cap default of 100 is raised only if p99
   `WaitingForTaskSlot` misses 30s while that task time is high (3.5).

## 2. How the problem is solved

### 2.1 Approach

Both waits leave the worker, and a CRV's progress is stored on the CRV itself so any later pass,
including one after a restart, can resume from it.

| Wait | Before | After |
|---|---|---|
| CNS CreateVolume task | worker parked in `waitOnTask` | submit, persist `status.cnsTaskID`, return |
| PVC bind | per-CR watch, up to 60s | one `Get`, then `RequeueAfter` |

Reconcile becomes **multi-pass**: each pass does the work that is ready and returns. A CRV is woken
when its task completes instead of being held until then.

```mermaid
flowchart LR
    W["Workers<br/>Reconcile"] -->|"submit task,<br/>persist cnsTaskID"| VC[("vCenter / CNS")]
    W -->|"watch(task)"| T["cnsTaskTracker"]
    T -->|"AddTask"| LV["Listview"]
    VC -->|"push completion"| LV
    LV --> G["goroutine per task"]
    G -->|"outcome"| T
    G -->|"GenericEvent"| Q[("Work queue")]
    Q --> W
```

### 2.2 Completion is pushed by the listview, not polled

The listview multiplexes every registered task onto one `WaitForUpdates` session against vCenter
and pushes completions. Watching N tasks costs one connection and no periodic reads. Polling
`TaskInfo` per task per interval would reintroduce exactly the vCenter load the listview exists to
avoid.

`AddTask` only registers a channel; it does not need a blocked goroutine. The change is **who owns
that channel**. Instead of a reconciler worker, a bare goroutine in `cnsTaskTracker` parks on it,
records the outcome, and wakes the CRV with a `GenericEvent`. That goroutine holds no work-queue
slot and blocks no other CRV. Checking a task during reconcile is a map lookup and costs no vCenter
call.

Two listview properties shape the tracker:

- `processTaskUpdate` drops an update when no channel is registered for the task, so `RemoveTask`
  cannot be deferred at submit time the way `waitOnTask` does it. It runs after the result has been
  received. The result is published first and the task stays marked as watched (retiring) until
  removal finishes; a retiring task is read directly rather than subscribed to again, so a stalled
  removal neither delays the CRV nor removes a replacement subscription.
- Its send is non-blocking, so a full channel silently discards the result. Each task gets its own
  channel with capacity 1.

Registration and removal must not be serialized across the whole process. The listview is shared by
every CNS operation in the CSI process, so a lock held across each vCenter round trip becomes the
throughput ceiling for all of them under a burst. Registration and removal therefore hold the
listview lock shared and run concurrently; only the view lifecycle holds it exclusively (3.8).

### 2.3 Supporting decisions

| Decision | Why |
|---|---|
| **In-flight cap**, `MAX_INFLIGHT_CNS_TASKS_REGISTER_VOLUME` (default 100) | Keeps a registration burst from taking over CNS's shared execution capacity. CNS executes at most 128 tasks at a time per vCenter for every client -- the provisioner, the attacher, this syncer and other Supervisors -- queues up to 4000 (10 per disk path), and rejects the excess with a `CnsFault`, which the submit path retries. A cap above 128 adds no throughput; the extra tasks only wait inside CNS in front of everyone else's work. 100 stays below that and matches external-provisioner's per-process concurrency. A default of 40, matching the old worker pool, became the bottleneck of a burst while vCenter idled (1.3). See 3.5 for how 100 compares with a higher cap. |
| **Capacity returns when CNS finishes** | A slot stops counting against the cap as soon as its task publishes `Succeeded` or `Failed`, not when the CRV's next reconcile consumes the result. The cap then bounds vCenter-side work instead of reconcile queue latency. `Unknown` keeps the slot. |
| **Waiting CRVs poll** | A CRV refused a slot retries every 5s (`cnsSlotRetryInterval`). With the listview lock no longer serialized and slots freed on completion, a slot is held for roughly the task time plus a few seconds, so a burst drains quickly (3.5). |
| **Distinct `Unknown` task state** | A nil listview `TaskInfo` can mean a terminal task error or a lost session. The listview tells them apart by sentinel: `ErrTaskFailed` only for a task vCenter reported in the error state, `ErrTaskMonitoring` for a lost session. `ErrTaskFailed` is recorded as `Failed`, and its message names the vCenter fault type, for example `(vim.fault.InvalidState)`; anything else is `Unknown` and the task is read directly. Inconclusive reads retain the task ID and slot; a confirmed missing task follows the CNS lookup and recovery procedure in 3.4. |
| **Settle submitted work before admission** | A changed StorageClass or policy must not prevent a completed CNS task from being checkpointed and its slot released. Admission is still checked before PV or PVC creation. |
| **Deletion waits for an in-flight task** | Dropping the finalizer while a task runs would delete the CRV and orphan the volume the task creates. The finalizer is held until the task settles, then any volume it created is cleaned up. |
| **Deletion after bind does not undo the registration** | Once `PvcBound=True`, the volume, PV and PVC belong to the workload even if `registered` is still false. Unregistering it would pull a disk from a live VM and a bound PVC, and a CNS fault doing so used to requeue forever and leave the namespace `Terminating`. The finalizer is released; PVC and PV deletion own the volume. See 3.6. |
| **Deletion cleanup is bounded** | A CNS cleanup fault during deletion is retried with growing backoff for `cnsCleanupDeadline` (10m) from the deletion timestamp, then recorded in `status.error` and a Warning event, and the finalizer is released. A leaked CNS registration can be reclaimed later; a namespace stuck in `Terminating` cannot without manual edits. |
| **`DiskURLPath` volume name from the CRV UID** | Every attempt for one CRV uses `static-pv-<uid>`, so a volume whose task reference was lost can still be found by name. |
| **CreateVolume latency metric recorded in the tracker** | `Manager.CreateVolume` timed its blocking call. That call is gone from this path; without this the metric would silently stop for registrations. |
| **CNS fault handling unchanged** | A failed task still writes `status.error` and retries indefinitely. Classifying faults as permanent needs agreement with VM Operator first, because a misclassification wedges a VM that currently self-heals. Transient host faults such as `InvalidState`, and CNS rejecting a create because its queue is full, deliberately stay on the per-CR backoff (1s, doubling, 5 minute ceiling): the first six retries take about 63s in total, and in the burst no disk failed more than 4 times. A fixed retry for classified faults is follow-up work, only if backoff makes a VM miss its deadline. |

### 2.4 Observable progress: status conditions

Because a registration is now spread over several passes, the CR has to say where it is. That
progress is published as `status.conditions`, the same `[]metav1.Condition` pattern
`CnsNodeVMBatchAttachment` already uses, written with the shared `pkg/common/conditions` helpers.
A future step in the flow is then one more condition type rather than a new field or a new enum
value.

| Field | Status | Meaning |
|---|---|---|
| `status.registered` | existing, required | Unchanged. The completion signal. |
| `status.error` | existing, optional | Unchanged. Last error, free text. |
| `status.conditions` | **new**, optional | Step-by-step progress and the reason the CR is not ready. |
| `status.cnsTaskID` | **new**, optional | vCenter task MoRef of the in-flight CreateVolume. See 2.5. |

`registered`, not `Ready`, remains the completion signal for existing consumers. The two are always
written in the same patch, so they cannot disagree.

#### Type definition

```go
// Conditions describes the observed progress of this registration.
// +optional
// +patchMergeKey=type
// +patchStrategy=merge
// +listType=map
// +listMapKey=type
Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
```

The type also gains the two accessors the `conditions` package requires, exactly as
`CnsNodeVMBatchAttachment` declares them:

```go
func (in *CnsRegisterVolume) GetConditions() []metav1.Condition  { return in.Status.Conditions }
func (in *CnsRegisterVolume) SetConditions(c []metav1.Condition) { in.Status.Conditions = c }
```

Condition types are declared as constants next to the existing ones, so a consumer never has to
spell a literal:

```go
const (
    // ConditionReady reflects the overall state of the registration.
    // conditions.ReadyConditionType in the shared package is the same string.
    ConditionReady = "Ready"
    // ConditionSpecValidated reflects whether the spec passed validation.
    ConditionSpecValidated = "SpecValidated"
    // ConditionCnsVolumeRegistered reflects whether CNS has registered the disk.
    ConditionCnsVolumeRegistered = "CnsVolumeRegistered"
    // ConditionVolumeAccessible reflects whether the registered volume is
    // reachable and usable from this cluster.
    ConditionVolumeAccessible = "VolumeAccessible"
    // ConditionPvcBound reflects whether the PVC for the volume is bound.
    ConditionPvcBound = "PvcBound"
    // VMDeleteProtectionConfigured means the required keepAfterDeleteVm clear is
    // recorded on the PVC, or this registration does not require clearing.
    ConditionVMDeleteProtectionConfigured = "VMDeleteProtectionConfigured"
    // ConditionStorageQuotaCharged means this registration must not charge the
    // volume to the StoragePolicyUsage again.
    ConditionStorageQuotaCharged = "StorageQuotaCharged"
)
```

#### Condition types

Each condition is a durable fact about the registration, and `True` means that step is done. A CR
progresses left to right; the leftmost condition that is not `True` is where it is stuck, and its
`reason` and `message` say why.

```mermaid
flowchart LR
    A["SpecValidated"] --> B["CnsVolumeRegistered"] --> C["VolumeAccessible"] --> D["PvcBound"] --> P["VMDeleteProtectionConfigured"] --> E["Ready"]
```

| Condition | `True` means | Set to `False` while |
|---|---|---|
| `SpecValidated` | The spec's own fields are well formed and, if a `storageClassName` is given, its storage policy is assigned to this namespace. No CNS call has been made yet. | The spec is malformed, or the namespace is not entitled to the requested storage policy. |
| `RestoreValidated` | Restore preconditions and admission checks passed, or restore is not required. | Prerequisites/ownership cannot be read, another attempt is active, or another registration owns the restore. |
| `CnsVolumeRegistered` | CNS has registered the disk and the volume exists. | The CRV is waiting for an in-flight task slot, or its CNS task is running, failed, or in an indeterminate state. |
| `VolumeAccessible` | The registered volume's datastore is reachable from this cluster, its storage policy is compatible and present, and any host-local topology has been resolved. These are checked **against the volume CNS returned**, so they can only run once it exists. | A check against the registered volume failed. The CNS volume is deleted on this path, so the registration is undone rather than left half-made. |
| `PvcBound` | The PV and PVC exist and the PVC reached `Bound`. | The Kubernetes objects are being created, or the PVC has not bound yet. |
| `VMDeleteProtectionConfigured` | The required `keepAfterDeleteVm` clear succeeded and was recorded on the PVC, or clearing is not required. | Clearing or persisting its result has not succeeded; retries do not block binding. |
| `RestoreMetadataConfigured` | Restored CVI handover completed, including a warning-only unseeded result, or handover is not required. | CVI handover or its condition write has not succeeded. |
| `StorageQuotaCharged` | This registration charged the volume to its StoragePolicyUsage, or left it to the full sync to count, and must not charge it again. `Ready` does not mirror it. | The charge is known not to have been applied and will be retried. |
| `Ready` | Registration is complete. `True` exactly when `registered=true`. | Any of the above is not yet `True`, or the final bookkeeping is still in progress. |

**Conditions are set lazily and never removed.** A condition appears the first time the controller
evaluates that step, so a CRV that has not reached the CNS submit has no `CnsVolumeRegistered`
condition at all. An absent condition means "not yet evaluated", which is distinct from `False`.
A condition is never deleted once set, and never regresses merely because a pass retried. This is
what replaces a single mutable phase value: no write can regress an earlier step as a side effect.
A condition does return to `False` when the fact it reports stops being true, which happens in
two places: a terminal accessibility failure deletes the CNS volume, so `CnsVolumeRegistered` is
republished as `False`, and a quota charge that was not applied republishes `StorageQuotaCharged`
as `False`.

`StorageQuotaCharged=True` is also read back by the controller. The charge is additive, while the
full sync creates missing CnsVolumeInfo CRs and sets `Used` to an absolute total, so the charge is
skipped if the CnsVolumeInfo already exists (UBMCNS-2973). The condition covers a failure between the
charge and the CnsVolumeInfo create. It is persisted before the charge and returns to `False` only if
the charge is known not to have been applied.

`PvcBound=True` is **not** purely informational either. It is the durable
record that the registration reached binding. `reconcileDelete` reads it (3.6) because by the time
a delete is reconciled, owner-reference garbage collection has usually removed the PVC and it
cannot be consulted directly. Three rules keep it reliable:

- **Persisted before any post-bind step.** The bind is published with an error-returning variant
  of the condition writer. If that patch fails, the pass requeues without running VM-delete
  protection, quota or CnsVolumeInfo work. Every other condition write stays best-effort.
- **Never downgraded.** A later pass that sees the PVC unbound requeues but leaves `True` in place.
- **The PVC is never recreated after bind.** If `PvcBound=True` and the PVC is gone or terminating,
  its owner is deleting it. The pipeline stops with `Ready=False, reason=PvcTerminating` instead of
  creating a new, unbound PVC, which would leak and would move `PvcBound` back to `False`. This
  check reads only persisted state, so it also holds after a syncer restart.

#### Reasons

Every condition carries a `reason`. The CRD requires it (`minLength: 1`, pattern
`^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$`), so reasons are CamelCase with no spaces or hyphens.
The reasons are the diagnostic payload: they are what used to be invisible.

| Condition | `status` | `reason` | Meaning |
|---|---|---|---|
| `SpecValidated` | True | `Validated` | Checks passed. |
| | False | `InvalidSpec` | The spec itself is malformed or incomplete. |
| | False | `StoragePolicyNotAssignedToNamespace` | The `storageClassName`'s policy is not assigned to this namespace. Checked before task submission and again before PV/PVC creation; settling a previously submitted task does not depend on this check. |
| | False | `StoragePolicyLookupFailed` | The policy for the StorageClass could not be resolved or its assignment could not be verified. |
| `RestoreValidated` | True | `Validated` / `NotRequired` | Restore preconditions passed or the feature does not apply. |
| | False | `WaitingForRestoreOwner` | Another attempt is active; retry without changing `status.error`. |
| | False | `RestorePrecheckFailed` | Prerequisite, ownership read or reservation persistence failed; retry. |
| | False | `RestoreNotProcessed` | Another registration stamped the volume; durable marker, no retry. |
| `RestoreMetadataConfigured` | False | `ConfiguringRestoreMetadata` | Initial handover attempt after binding and VM-delete protection. |
| | False | `RestoreMetadataFailed` | Retry the complete handover; do not publish registration success. |
| | True | `RestoreMetadataConfigured` / `NotRequired` | Handover completed or is not applicable. |
| `CnsVolumeRegistered` | True | `Registered` | The CNS volume exists. |
| | False | `WaitingForTaskSlot` | No in-flight slot is free. The CRV retries every 5s. Nothing has been sent to CNS. |
| | False | `CnsTaskRunning` | The task is submitted and running. No worker is held. |
| | False | `CnsTaskFailed` | CNS reported a terminal fault. **Retried**, not terminal. |
| | False | `CnsTaskStateUnknown` | The task's state could not be determined. The task ID and slot are kept while its state is resolved. |
| `VolumeAccessible` | True | `Accessible` | The registered volume is usable from this cluster. |
| | False | `DatastoreNotFound` | A host-local volume's datastore is not present in the namespace's clusters. **Terminal.** |
| | False | `HostLocalPolicyIncompatible` | The host-local storage policy is not compatible with the datastore the disk lives on. **Terminal.** |
| | False | `TopologyUnresolved` | The accessible topology for a host-local volume could not be resolved. **Terminal.** |
| | False | `DatastoreNotAccessibleToAZClusters` | On a stretched supervisor, the datastore is not accessible to any active AZ cluster. **Terminal.** |
| | False | `DatastoreNotAccessibleToCluster` | The datastore is not accessible to all nodes in the cluster. **Terminal.** |
| | False | `StoragePolicyMissing` | The registered volume has no storage policy associated with it. **Retried**, not terminal. |
| | False | `HostLocalCheckFailed` | Whether the policy is host-local, or whether it is compatible with the datastore, could not be determined. A transient vCenter or PBM error. **Retried.** |
| | False | `CleanupPending` | A terminal check failed but deleting the CNS volume did not succeed, so the outcome is retried until the volume is gone. |
| `PvcBound` | True | `Bound` | The PVC is bound. |
| | False | `ConfiguringK8sResources` | Creating the PV and PVC and applying topology and volumeMode fixes. |
| | False | `WaitingForBind` | PV and PVC exist; one `Get` every 2s until the PVC binds. While waiting, a pass reads only the PVC and its PV and writes no status; the full pipeline resumes once the PVC binds, or if the PVC or the PV is missing. |
| `VMDeleteProtectionConfigured` | False | `ClearingKeepAfterDeleteVm` | Initial configuration attempt after binding. |
| | False | `ClearKeepAfterDeleteVmFailed` | A lookup or VSLM call failed; retry after 5s. |
| | False | `ClearKeepAfterDeleteVmTimedOut` | The attempt exceeded its deadline; retry after 5s. |
| | False | `PersistClearResultFailed` | The clear succeeded but its PVC annotation could not be persisted; retry the idempotent clear. |
| | False | `PvcTerminating` | The PVC is gone (`NotFound`) or has a deletion timestamp, so its VirtualMachine is already being destroyed. **Terminal**: the clear is abandoned, not retried, and the outcome is recorded in the in-memory terminal guard so earlier-scheduled requeues are absorbed. |
| | True | `KeepAfterDeleteVmCleared` | The successful clear is recorded on the PVC. |
| | True | `NotRequired` | The PVC is outside the registration-time clearing rules. |
| `StorageQuotaCharged` | True | `ChargeAttempted` | The volume was charged or is counted by the full sync. If the outcome is unknown, the next full sync corrects `Used`. |
| | False | `ChargeNotApplied` | Nothing was written; the charge is retried. |
| `Ready` | True | `Registered` | Written in the same patch as `registered=true`. |
| | False | `Finalizing` | The PVC is bound; CnsVolumeInfo and StoragePolicyUsage bookkeeping is in progress. |
| | False | `PvcTerminating` | The PVC was bound and is now gone or terminating, found at any later step. **Terminal**, recorded in the in-memory terminal guard; the PVC is not recreated. |
| | False | *the blocking condition's reason* | Mirrors the leftmost condition that is not `True`. |

A `False` condition is not by itself terminal, and a reader must not infer "give up" from `False`.
Terminality is carried by the reason, and the reasons marked **Terminal** above are exactly the
paths that already returned without requeuing before this change — all of them post-registration
accessibility checks. Everything else retries, including `CnsTaskFailed`, every `SpecValidated`
failure, and `StoragePolicyMissing`.

Three consequences of these checks running after registration:

- **A terminal failure undoes the registration.** The CNS volume is deleted by `cleanupCNSVolume`,
  so `CnsVolumeRegistered` stops being true in fact. It is republished as `False` with reason
  `VolumeCleanedUp` in the same patch as the `VolumeAccessible` failure, rather than being left
  claiming a volume that no longer exists.
- **A volume owned by another registration is not deleted.** `cleanupCNSVolume` reports that it
  skipped a volume carrying the restore stamp of another `CnsRegisterVolume`. The failure stays
  terminal, but `CnsVolumeRegistered` is then published as `False` with reason
  `VolumeOwnedByOtherRegistration` instead of `VolumeCleanedUp`, and this CR's `cnsVolumeID`
  checkpoint and restore reservation are released.
- **Cleanup failure defers the verdict.** If `cleanupCNSVolume` itself fails the pass requeues
  instead of returning terminally, so the terminal reason is only published once the volume is
  actually gone. Until then the reason is `CleanupPending`.

#### How conditions are written

- `conditions.MarkFalse(instance, type, reason, format, args...)` and
  `conditions.MarkError(instance, type, reason, err)` are used directly for the `False` cases.
- For the `True` cases the controller uses `conditions.Set` with an explicit condition rather than
  `conditions.MarkTrue`, because `MarkTrue` hard-codes `reason` to the literal `"True"`
  (`setter.go:42`), which carries no information. `Set` takes `Reason: Validated`, `Registered` or
  `Bound` as listed above.
- `Ready` is **mirrored** from the step conditions by `applyConditions`: unless a caller sets it
  explicitly, it republishes the reason of the leftmost step that is not `True`. That is what lets
  the `Ready` condition, and the kubectl column reading it, answer "why is this CR not registered
  yet" without the reader walking the array.
- Three cases set `Ready` explicitly, and mirroring then stands aside:
  `registered=true` publishes `Ready=True` in the **same patch** so the two can never be observed
  out of step; `Finalizing` is set when every step is satisfied and there is nothing left to mirror;
  and a terminal accessibility failure sets `Ready` to the accessibility reason, because
  `CnsVolumeRegistered` is an earlier step and plain mirroring would surface `VolumeCleanedUp` —
  the consequence — where the operator needs the cause.
- `conditions.SetSummary` is not used: it would be a second write, observable out of step with
  `registered`.

#### Time in state

`conditions.Set` updates `lastTransitionTime` only when `status`, `reason` **or** `message` changes
(`setter.go:33-36`); re-stating an identical condition leaves it untouched. The age of the blocking
condition is therefore how long the CRV has been in that exact state, not how recently it was
reconciled, which is what separates a progressing registration from a stalled one. No separate
top-level timestamp field is needed.

Because `message` participates in that comparison, messages must be stable for a given state. A
message that embeds a changing value — a retry count, an elapsed time, a timestamp — would move
`lastTransitionTime` on every pass and destroy the signal. Volatile detail belongs in logs and
events, not in a condition message.

Reading a stuck CR: `CnsVolumeRegistered=False, reason=WaitingForTaskSlot` for a long time means it
is queued behind the cap (the syncer logs `N in flight`); `reason=CnsTaskRunning` means
CNS is slow; `PvcBound=False,
reason=WaitingForBind` means the PVC is not binding.

#### Consumer rules

- **Look conditions up by type, never by index.** `conditions.Set` sorts the array with `Ready`
  first and the rest alphabetically by type (`conditions.go:247`), so the stored order is not the
  progression order and changes as conditions are added.
- **Treat an absent condition as unknown**, not as `False`. CRs last written by a controller that
  predates this change carry no conditions at all.
- **`observedGeneration`** is set from `metadata.generation` on each condition, so a condition left
  over from an earlier spec generation is identifiable.
- Every condition always carries all five required keys — `type`, `status`, `reason`,
  `lastTransitionTime` and `message`. `message` may be the empty string.

Printer columns: `PVCName`, `Registered`, `Ready`, `Reason`, `Age`, where `Ready` and `Reason` read
the `Ready` condition by JSONPath, for example
`.status.conditions[?(@.type=='Ready')].reason`.

### 2.5 The in-flight CNS task reference

Submitting the CNS task and returning means the task MoRef has to survive until a later pass can
act on it, including a pass in a different process after a syncer restart. It is stored on the CR
as `status.cnsTaskID`:

```go
// CnsTaskID is the vCenter managed object ID of the in-flight CNS CreateVolume
// task for this CR, while one is running.
// +optional
CnsTaskID string `json:"cnsTaskID,omitempty"`
```

The value is the `Value` of the task's `ManagedObjectReference` — a vCenter-assigned identifier such
as `task-12345`. A later pass rebuilds the full reference as
`ManagedObjectReference{Type: "Task", Value: status.cnsTaskID}`.

It is on `status` rather than `spec` or an annotation because it is controller-owned observed
state: the status subresource is not writable by tenants, where an annotation would be. There is no
other durable copy for this path — the controller writes no `CnsVolumeOperationRequest`, and the
volume manager skips its in-memory task map for statically provisioned specs, which every
registration spec is.

#### Lifecycle

| Point | `status.cnsTaskID` |
|---|---|
| Before the first submit | Empty or absent. The next pass submits. |
| Immediately after a successful submit | Set to the task MoRef value, before anything else is done with the task. |
| While the task runs | Unchanged. Each pass reads it, rebuilds the reference, and either finds a recorded outcome or re-subscribes to the listview. |
| Task succeeded | Atomically replaced by `status.cnsVolumeID`, then `CnsVolumeRegistered=True` is published. Subsequent passes query the persisted volume ID and resume Kubernetes work. |
| Task failed | Cleared, `status.error` is set and `CnsVolumeRegistered=False, reason=CnsTaskFailed`. The next pass submits a new task. |
| Task state unknown | **Kept**, along with the in-flight slot. The CR must not resubmit while a task it cannot see may still be running. |
| Task confirmed missing | Query CNS by volume ID, or deterministic name for a disk URL, scoped to the cluster. Checkpoint one matching volume; when none is found, clear the task and retry admission before a replacement submission. Query errors or ambiguous results retain the task and slot. |
| CR deleted with a task in flight | Kept until the task settles; the finalizer is held meanwhile. A successful task is replaced with the volume ID checkpoint before cleanup. |

A failed task ID is not reused. A successful task becomes `status.cnsVolumeID` in the same
optimistically locked status patch that clears its task ID. This optional controller-owned string
is a recovery checkpoint, not a snapshot size or caller-supplied restore input. Its schema ships
in the embedded CRD; conditions remain informational. The backend is queried before reusing the
ID. Transport errors never authorize a new task; an authoritative missing-volume response clears
the checkpoint for a later attempt. Cleanup clears it after undoing CNS registration.

This closes the task-success-to-PV gap and avoids repeated CNS submissions while waiting for
binding, VM-delete protection or CVI handover, including after task retention expires in vCenter.

#### Writing it

- `setInstanceCnsTaskID` returns its error, unlike condition writes which are best-effort. If the
  reference cannot be stored, the submitted task has no durable pointer and the caller must decide
  what to do, so the error cannot be swallowed.
- It is written **before** the listview subscription is attempted. A failed subscription is
  recoverable from a stored reference; a stored reference that was never written is not.
- If the task-ID write fails, retain the reference in the tracker's capacity slot and retry the
  write on the next pass. Do not resubmit in the same process. A crash before the task ID becomes
  durable still leaves the existing submit/persist uncertainty window; the restore reservation
  prevents a different CR from taking over, but cannot recover the lost task reference itself.
- `persistCnsExecution` uses a resourceVersion precondition; conflicts return to a fresh reconcile.
  The successful result is kept in memory until its status write succeeds. Diagnostic status
  patches omit unchanged execution fields, so a condition write cannot overwrite a newer task ID.
- Reconcile reads the CR through the uncached API reader before making execution decisions.

### 2.6 Compatibility

The CRD change is additive and optional, and nothing outside CSI writes this status:

- **VM Operator** vendors the types in `external/vsphere-csi-driver/api/v1alpha1/`, where
  `CnsRegisterVolumeStatus` declares only `Registered` and `Error`. It reads `Status.Registered` and
  `Status.Error`, and only ever performs `Get`, `Create` and `Delete` on the CR; it never writes
  status. Unknown status fields are simply not decoded into its struct, so conditions cannot be
  clobbered by it and nothing breaks if it never re-vendors.
- **`VKSRegisterVolume`**, the in-tree consumer, is read-only and reads only `Spec.PvcName`,
  `Status.Registered` and `Status.Error`. Untouched, as is its guest-flavor and FSS gating.
- **VM Operator e2e** waits on `status.registered`, which is written at the same points as before.
- `registered` and `error` keep their exact meaning. The additions are `conditions`,
  `cnsTaskID` and `cnsVolumeID`, all optional.
- No change to the `volumes.Manager` or `ListViewIf` interfaces, and the syncer's volume manager
  still gets no operation store. The listview's internal locking changes (3.8): task registration
  and removal no longer serialize, for every CNS operation in the process. Caller-visible results
  and error types are unchanged; the `ErrTaskFailed` message now also names the fault type. Every
  caller matches it with `errors.Is`.

## 3. How it is implemented

### 3.1 Components

| Component | File | Responsibility |
|---|---|---|
| `SubmitCreateVolumeTask`, `GetCreateVolumeTaskResult`, `DecodeCreateVolumeTaskResult`, `TaskListView` | `pkg/common/cns-lib/volume/async_create.go` | Submit without waiting; one-shot task read; decode a listview result. Decoding delegates to the same unexported helpers `Manager.CreateVolume` uses, so both paths agree on what a response means, including `CnsAlreadyRegisteredFault` → success, which makes resubmission safe. |
| `ListViewImpl` locking (`viewLock`) | `pkg/common/cns-lib/volume/listview.go` | Shared lock for task registration and removal, exclusive for the view lifecycle (3.8). |
| `cnsTaskTracker` | `cnsregistervolume/tasktracker.go` | Per-task watcher goroutines, completed-outcome map, in-flight slot accounting, latency metric, wake-ups. |
| `submitOrPollCreateVolume` and helpers | `cnsregistervolume/asyncregister.go` | Submit-or-resume, outcome handling, direct-read fallback, `isPVCBoundNow`, delete with task in flight. |
| `Reconcile`, `reconcileDelete`, status helpers | `cnsregistervolume_controller.go` | Condition publication, event source registration, finalizer handling. |
| CRD and types | `pkg/apis/cnsoperator/cnsregistervolume/v1alpha1`, `config/cnsregistervolume_crd.yaml` | New status fields and printer columns. |

### 3.2 Reconcile flow

```mermaid
flowchart TD
    A["Reconcile"] --> B{"Deleting?"}
    B -->|Yes| DEL["reconcileDelete (3.6)"]
    B -->|No| C{"registered?"}
    C -->|Yes| END0["Done"]
    C -->|No| V["Add finalizer, validate spec<br/>mark SpecValidated"]
    V --> R{"cnsVolumeID set?"}
    R -->|Yes| ACC
    R -->|No| S{"cnsTaskID set?"}
    S -->|No| SUB["Take slot, submit task,<br/>reserve restore if applicable,<br/>persist cnsTaskID, watch<br/>(return, worker free)"]
    S -->|Yes| POLL["Resolve task (3.4)"]
    POLL -->|succeeded| ACC["mark CnsVolumeRegistered<br/>check datastore and policy<br/>against the returned volume"]
    POLL -->|"running / unknown / failed"| WAIT["Return and wait"]
    ACC -->|not usable| CLEAN["Delete the CNS volume,<br/>VolumeAccessible=False<br/>(terminal, or retry)"]
    ACC -->|usable| K8S["mark VolumeAccessible<br/>create PV and PVC"]
    K8S --> BIND{"PVC Bound?"}
    BIND -->|No| R2["Requeue 2s"]
    BIND -->|Yes| PROTECT["mark PvcBound<br/>configure VM-delete protection<br/>(30s attempt deadline)"]
    PROTECT -->|failure| MOOT{"PVC gone or<br/>terminating?"}
    MOOT -->|No| R5["mark VMDeleteProtectionConfigured=False<br/>registered remains false<br/>requeue 5s"]
    MOOT -->|Yes| ABANDON["VMDeleteProtectionConfigured=False,<br/>reason=PvcTerminating<br/>record terminal, no requeue"]
    PROTECT -->|cleared or not required| FIN["mark VMDeleteProtectionConfigured=True<br/>metadata and quota bookkeeping<br/>registered=true and Ready"]
```

Each box that says "return" releases the worker. Requeue intervals:

| Constant | Value | Purpose |
|---|---|---|
| `cnsTaskSafetyRequeue` | 10s | Backstop if a completion wake-up is lost. Completion normally arrives as a push, so this is not a poll. |
| `cnsSlotRetryInterval` | 5s | Retry of a CRV waiting for a slot. |
| `pvcBindPollInterval` | 2s | Re-check an unbound PVC with one `Get`. |
| `vmDeleteProtectionRetryInterval` | 5s | Retry flag configuration independently of the general exponential backoff. |
| `vmDeleteProtectionClearTimeout` | 30s | Bound one flag-configuration attempt, including its VM lookup and PVC annotation write. |

A dropped wake-up therefore costs latency, never progress.

#### VM-delete-protection configuration after binding

[UBMCNS-1582](https://vmw-jira.broadcom.net/browse/UBMCNS-1582) reports VSLM
`keepAfterDeleteVm` clear failures followed by exponential retry delays that block
PV creation and PVC binding. It does not establish that individual clear calls
are slow. Move `clearKeepAfterDeleteVmIfNonRemovable` after confirming PVC Bound,
before CnsVolumeInfo/quota bookkeeping and before `setInstanceSuccess`. A failed
clear must not repeatedly execute the additive quota updates. This placement
avoids introducing that retry path. If a later finalization/status write fails,
`StorageQuotaCharged` and the existing CnsVolumeInfo keep the retry from charging again.

The applicability rules are unchanged: a VirtualMachine DataSourceRef and a
matching VM volume with `removable=false`. Only `keepAfterDeleteVm` is cleared;
CBT and other FCD control flags are preserved. A successful clear is followed by
persisting `AnnVMDeleteProtectionCleared=true` on the PVC. A retry with that marker
skips the VM lookup and VSLM call. Conditions remain informational and are not
used as completion checkpoints. If the clear succeeds but the annotation write
fails, retry the idempotent clear rather than reporting registration success.

`registered` remains false until this step and final bookkeeping succeed. A
restart re-enqueues the unfinished CR and re-evaluates the PVC; no in-memory
state is needed for the flag operation. The new condition is included after
`PvcBound` in Ready mirroring. Stable failure reasons/messages retain their
transition time across identical retries. Warning events are emitted without
`recordEvent`'s exponential-backoff side effect. Each VSLM call logs its elapsed
time and result, while failure logs report the retry interval, distinguishing
remote-call time from time spent waiting between attempts.

The 30s child context bounds this synchronous attempt, but it still occupies a
worker while the call is running. Status reporting uses the parent context after
the attempt ends. The volume manager also supplies its standard operation timeout
when no caller deadline exists, covering other callers without lengthening the
controller's deadline. These bounds are initial values for end-to-end validation,
not a promise of completion within the test's 40s polling window.

**VM deleted before the clear completes.** CNS registers every FCD with
`keepAfterDeleteVm` set. If the VM is deleted after binding but before the clear
lands, vSphere preserves the FCD; `DeleteVolume` removes it later with the PVC, but
the VM home directory is left on the datastore. The controller cannot prevent that
outcome once the destroy has begun. It must, however, not get stuck in it: owner-
reference garbage collection removes the PVC (and the CRV) while the clear is still
being retried, so the clear keeps failing (a CNS fault, or a successful clear whose
annotation write finds the PVC gone).

So after a failed attempt the PVC is re-read (the copy in hand predates an attempt
that may have taken up to `vmDeleteProtectionClearTimeout`). If it is `NotFound` or
carries a deletion timestamp, VM Operator, which owns it through the VirtualMachine,
is destroying the VM and a later clear cannot change what vSphere leaves behind. The
step is abandoned with the terminal reason `PvcTerminating` and returns without a
requeue. Any other read error counts as "still worth trying", so an API blip does
not abandon a clear that could still land.

Returning without a requeue does not cancel a requeue scheduled earlier, such as the
task safety requeue. If that requeue arrives before the CR is marked for deletion,
it would run the pipeline again, retrying the clear or recreating the deleted PVC.
So the abandon is recorded in `terminalFailures` (UID and generation), the same guard
a terminal accessibility failure uses, and such a requeue is absorbed. The record is
in memory only. After a restart, the "never recreated after bind" rule in 2.4 reaches
the same outcome from the persisted `PvcBound=True`. PVC reads bypass the informer
cache, so a newly created PVC cannot read as `NotFound` and be abandoned by mistake.

Deletion with a bound PVC and an incomplete protection step releases the finalizer
without unregistering the volume (3.6). The syncer's owner-reference-based repair
remains separate from this registration-time requirement; do not rely on it to
justify early success.

Status patches adopt the whole object returned by the API server into the working CR. Otherwise,
condition writes make that object stale before the metadata update in `setInstanceSuccess`,
causing conflicts with the controller's own writes. Only the resourceVersion is not enough: a
fresh version on stale spec or metadata would let a later full update silently revert another
writer's change. Every status field is part of the patch, so no local status is lost.

The adopted object has an empty TypeMeta: the controller-runtime client decodes typed responses
without their GVK. The event recorder therefore must be built with the manager's scheme, which
registers `CnsRegisterVolume`, so it can resolve the kind for `involvedObject`. With client-go's
kubernetes scheme, every event recorded after a status patch is dropped with "no kind is
registered" (for example the `AccessMode ... is not supported` warning).

Regression coverage must verify binding before clearing; retry, timeout and
annotation-persistence failure conditions; stable transition times; recovery with
a fresh reconciler; annotation-based skipping; `NotRequired`; and success only
after clearing; abandonment with `PvcTerminating` when the PVC is gone or
terminating, and continued retry when the PVC read fails transiently. Validate powered-on and powered-off VM imports in the affected
build with separate timestamps for PVC creation, binding, clear attempts and CRV
completion. Snapshot-restore timeouts reported in the Jira are outside this fix.


### 3.3 Submit and complete

```mermaid
sequenceDiagram
    participant W as Worker
    participant T as Tracker
    participant VC as vCenter / CNS
    participant G as Task goroutine

    W->>VC: submit CreateVolume
    W->>W: persist cnsTaskID
    W->>T: watch(task), AddTask on listview
    W-->>W: return, worker is free
    VC-->>G: listview pushes completion
    G->>T: store outcome, mark retiring
    G->>W: GenericEvent wakes the CRV
    G->>T: RemoveTask, then clear watching
    W->>T: outcome(task), map lookup
    W->>W: persist cnsVolumeID and clear cnsTaskID, continue with PV and PVC
```

The wake-up uses a `source.Channel` watch registered in `add()`. The controller's
`GenerationChangedPredicate` overrides only `Update`, so Generic events pass through. Status writes
do not bump `metadata.generation`, so publishing a condition does not re-trigger the controller.

#### Inside `cnsTaskTracker`

One tracker is shared by every reconciler worker. It is created in `newReconciler` without a
listview or vCenter; the first reconcile that needs one binds both through `ensureInit`, because
the listview needs a live vCenter connection that is not guaranteed when controllers are
registered. All tracker state is in-memory and lives in a few maps behind a single mutex. The
durable record of a task is `status.cnsTaskID` on the CRV, never the tracker.

```mermaid
flowchart LR
    subgraph WK["Reconciler workers"]
        R["Reconcile"]
    end
    subgraph TR["cnsTaskTracker, every map guarded by mu"]
        SL["slots<br/>CRV to task ID<br/>empty ID means reserved"]
        WA["watching and retiring<br/>task ID to flag"]
        RS["results<br/>task ID to decoded outcome"]
        SA["submittedAt<br/>task ID to submit time"]
    end
    LV["Volume manager listview<br/>one WaitForUpdates session"]
    G["awaitResult goroutine<br/>one per watched task"]
    EV["taskEvents channel<br/>buffer of twice the cap"]

    R -->|"tryAcquireSlot, accountRunningTask,<br/>releaseSlot, forget, releaseCR"| SL
    G -->|"terminal outcome<br/>frees capacity"| SL
    R -->|"watch sets watching;<br/>isWatching, isRetiring"| WA
    R -->|"AddTask with a capacity-1 channel"| LV
    R -->|"outcome lookup"| RS
    LV -->|"TaskResult on the task's channel"| G
    G -->|"decode with 300s timeout,<br/>store if the CRV still holds the slot"| RS
    G -->|"set retiring; after removal<br/>clear watching and retiring"| WA
    G -->|"GenericEvent"| EV
    EV -->|"source.Channel enqueues the CRV"| R
    G -->|"RemoveTask"| LV
    G -->|"CreateVolume latency"| SA
```

| Map | Key | Written by | Purpose |
|---|---|---|---|
| `slots` | CRV | `seed`, `tryAcquireSlot`, `accountRunningTask`, `watch`, submit, `releaseSlot`, `forget`, `releaseCR` | Capacity accounting, see 3.5. An entry lives until the CRV consumes its task's result, but stops counting against the cap once that result is `Succeeded` or `Failed`. Also holds a submitted task ID whose `cnsTaskID` write failed, so the next pass persists it instead of submitting again. Before the first submission of a process, `seed` takes a slot for every CRV that already records a `cnsTaskID` (one uncached list), so tasks from before a restart count against the cap before anything new is admitted. |
| `watching` | task ID | `watch`, `awaitResult` | At most one subscription and goroutine per task. Cleared only after the subscription is removed. A watcher waits at most `cnsTaskWatchTimeout` (300s) for a push, then publishes `Unknown` so the task is read directly. |
| `retiring` | task ID | `awaitResult`, `forget`, `releaseCR` | The result is published but removal is still running. A pass that needs the task again reads it directly instead of subscribing. If removal fails, the listview removes the subscription later by task reference, so the task stays retiring until the CRV is done with it. |
| `results` | task ID | `awaitResult`; consumed by `forget` or `forgetResult` | Decoded outcome waiting for the CRV's reconcile. A lookup here costs no vCenter call. Publishing a `Succeeded` or `Failed` outcome returns the slot's capacity. |
| `submittedAt` | task ID | `watch`, `awaitResult` | Start of the submit-to-completion latency span. |

Lifecycle of one task inside the tracker:

```mermaid
stateDiagram-v2
    [*] --> Watching: watch marks the task and AddTask succeeds
    [*] --> NotWatched: AddTask fails
    NotWatched --> [*]: pass reads the task directly from vCenter
    Watching --> Retiring: listview delivers, outcome stored, CRV woken
    Retiring --> Removed: RemoveTask returns, or the task is marked for deletion
    Removed --> [*]: watching and retiring cleared
```

The outcome stored on entering `Retiring` is independent of removal. The CRV's reconcile consumes
it as soon as it is woken:

- `Succeeded`: persist `cnsVolumeID` and clear `cnsTaskID` in one patch, then `forget` drops the
  outcome and the CRV's slot entry. The capacity was already returned when the outcome was
  published.
- `Failed`: clear `cnsTaskID`, set `status.error` with a Warning event, then `forget`. A task vCenter
  reported in the error state reaches here directly: the listview delivers it as `ErrTaskFailed`
  with no `TaskInfo`, and the tracker records that as `Failed` rather than `Unknown`. The error
  names the fault type, so `status.error` and the event say which host-side fault it was.
- `Unknown`: `forgetResult` drops only the outcome and keeps the slot, then the task is read
  directly (3.4).

A pass that finds no outcome checks the task's state. A retiring task is read directly. A watched
task is left alone until the safety requeue. Any other task is subscribed again with `watch`. This
order means a new subscription is installed only after the previous goroutine has finished
removing its own, so that cleanup can never remove the replacement.

### 3.4 Resolving a recorded task

`pollCreateVolume` runs on every pass where `status.cnsTaskID` is set.

```mermaid
flowchart TD
    P["Task recorded"] --> O{"Outcome in tracker?"}
    O -->|No| RT0{"Retiring?"}
    RT0 -->|Yes| DIR
    RT0 -->|No| W{"Already watched?"}
    W -->|Yes| RQ["Requeue 10s"]
    W -->|No| AT{"AddTask ok?"}
    AT -->|Yes| RQ
    AT -->|No| DIR["Read task directly<br/>from vCenter once"]
    O -->|"Unknown result<br/>(lost session, expiry)"| DIR
    O -->|"Terminal result,<br/>incl. ErrTaskFailed"| ST{"State"}
    DIR --> ST
    ST -->|Succeeded| OK["Persist cnsVolumeID, clear cnsTaskID,<br/>CnsVolumeRegistered=True"]
    ST -->|Failed| F["Clear cnsTaskID, set error,<br/>reason=CnsTaskFailed,<br/>resubmit after backoff"]
    ST -->|"Unknown / Running"| U["Keep cnsTaskID and slot,<br/>requeue 10s"]
    DIR -->|"Task confirmed missing"| Q["Query CNS by ID or name and cluster"]
    Q -->|"One matching volume"| OK
    Q -->|"No volume"| RT["Clear cnsTaskID, retain restore reservation,<br/>retry admission before resubmission"]
    Q -->|"Error or ambiguous"| U
```

A consumed task result is never reused: a cleared or failed task ID leads to a new submit, not a
retry of the old task. A notification carrying `ErrTaskFailed` is already terminal and is handled
as `Failed` without a direct read. Before that was done, such a failure was re-read as `Unknown`;
the read could find the task already cleaned up by CNS, and the missing-task path below then
resubmitted with no `status.error`, no event and no backoff, which hid every host-side failure of a
burst. An unknown notification triggers a direct task read; an inconclusive read
never authorizes resubmission. Once a direct read confirms that the task object is missing, a CNS
query distinguishes an existing registration from one that needs a replacement task. A lookup by
known volume ID is used when available; disk-URL-only registrations use the deterministic name.
The query is scoped to the create spec's cluster. Multiple matches, incomplete results, unexpected
IDs and query errors retain the task reference. A restore reservation remains held across recovery
and replacement submission.

Submitted tasks are settled before StorageClass and policy checks. A successful task's volume ID
is checkpointed and its slot released even if admission now fails. The admission and restore
prechecks still run before Kubernetes resources are created.

### 3.5 In-flight cap and restart

#### How the cap is enforced

`MAX_INFLIGHT_CNS_TASKS_REGISTER_VOLUME` is read once in `newReconciler` through
`GetMaxWorkerThreads`. If it is unset, not an integer, or not positive, the default of 100 applies.
It bounds the slots that may still be load on CNS: reserved slots for a submission in progress, tasks
running on CNS, tasks in an unknown state, and a submitted task whose `cnsTaskID` write failed. A
task whose `Succeeded` or `Failed` outcome is published no longer counts, even before the CRV
consumes it. It is independent of `MaxConcurrentReconciles`, which bounds only the workers.

CNS executes at most 128 tasks at a time per vCenter, and that capacity is shared by every client:
the provisioner and attacher in the CSI controller, this syncer, and other Supervisors on the same
vCenter. Beyond it CNS queues up to 4000 queued or running tasks (10 per disk path) and rejects the
rest at once with a `CnsFault`, which the submit path treats as a submit error and retries with
backoff. So a cap above 128 adds no throughput: the extra tasks only wait inside CNS, in front of
every other client's creates and attaches, instead of in the syncer where waiting costs nobody
else anything. The default of 100 stays below CNS's execution capacity and matches the
per-process concurrency external-provisioner already uses. The cap also bounds what the syncer
keeps in flight: one watcher goroutine and one listview subscription per task.

A model of the 1000-volume burst (reconcile workers, work queue, slots, the listview lock and 128
CNS threads, calibrated against the failing run) compares 100 with a higher cap:

| CNS task time | Cap | VMs past 5 min | Registration p50 / p99 | Peak tasks queued inside CNS |
|---|---|---|---|---|
| 1.3s (measured) | 100 / 500 | 0 / 0 | 6s / 7s for both | 0 / 0 |
| 5s | 100 / 500 | 0 / 0 | 11s / 37s vs 10s / 12s | 0 / 14 |
| 15s | 100 / 500 | 0 / 0 | 61s / 150s vs 50s / 94s | 0 / 372 |
| 30s | 100 / 500 | 11 / 0 | 147s / 304s vs 115s / 222s | 0 / 372 |

A higher cap buys tail latency only when vCenter is slow, and only because CNS's queue is
first-come first-served while waiting CRVs poll (below). The price is up to about 370 registration
tasks queued in front of every other CNS client. 1.3s per task was measured with 0-5 creates
running, so the acceptance run records the real task time under load (1.3); the cap is raised
through `MAX_INFLIGHT_CNS_TASKS_REGISTER_VOLUME` only if p99 `WaitingForTaskSlot` misses 30s while
CNS task time is high.

```mermaid
flowchart TD
    A["Pass with no cnsTaskID and no cnsVolumeID"] --> P{"Submitted task ID<br/>held in this CRV's slot?"}
    P -->|Yes| PERSIST["Persist that cnsTaskID and resolve it,<br/>no new submit"]
    P -->|No| CHK["Admission checks pass"]
    CHK --> ACQ{"tryAcquireSlot under mu:<br/>CRV already holds a slot,<br/>or a slot is free?"}
    ACQ -->|No| WAIT["CnsVolumeRegistered=False,<br/>reason=WaitingForTaskSlot,<br/>requeue 5s, nothing sent to CNS"]
    ACQ -->|"Yes, slot reserved"| RES{"Restore reservation<br/>and submit succeed?"}
    RES -->|No| REL["releaseSlot,<br/>set error, retry with backoff"]
    RES -->|Yes| HOLD["Slot records the task ID,<br/>persist cnsTaskID, watch"]
```

The check and the insert happen in one critical section, so concurrent workers cannot both see
the last free slot. The slot is taken before the submit RPC, so the number of `CreateVolume` calls
in progress or running on CNS cannot exceed the cap. A repeat reconcile of the same CRV gets its
existing slot back. Slots are keyed by CRV, so they cannot be counted twice for one registration
and cannot be orphaned by losing a task reference.

#### Waiting for a slot

A CRV refused a slot publishes `WaitingForTaskSlot` and retries every `cnsSlotRetryInterval` (5s),
re-running the full pipeline on each pass. A freed slot goes to whichever waiting CRV's retry runs
next. This is the polling of 1.3, item 3, and it is left as it was: with registration no longer
serialized on the listview lock and capacity returned as soon as CNS finishes, a slot is held for
roughly the task time plus a few seconds. At 100 slots and about 1.3s per create, a line of 900
waiters clears in well under a minute, so the polling lasts a short window and adds at most about 5s
to a CRV's wait.

Slot lifecycle for one CRV:

```mermaid
stateDiagram-v2
    [*] --> Free
    Free --> Free: no slot free, WaitingForTaskSlot, retry in 5s
    Free --> Reserved: tryAcquireSlot succeeds
    Reserved --> Free: restore reservation or submit fails
    Reserved --> Holding: submit accepted, slot records the task ID
    Holding --> Holding: running, unknown, or cnsTaskID write failed
    Holding --> Finished: Succeeded or Failed published, capacity returned
    Finished --> Free: outcome consumed
    Holding --> Free: missing task resolved by CNS lookup
    Holding --> Free: checkpoint read shows no task, or CRV registered or gone
    Free --> Holding: restart resumes a recorded cnsTaskID
```

Every transition back to `Free` follows a durable settlement: the checkpoint was written, the
failure was recorded, or the CRV no longer exists. That is why no failure path can keep a slot
forever. `Finished` keeps only the CRV's link to its task until the result is consumed; its capacity
is already back in the pool. The slot stays counted while the outcome is unresolved, so an
unresolved task can neither be resubmitted nor have its capacity reused.

The cap can be exceeded in one case only. Before the first submission after a syncer restart, `seed`
takes a slot for every CRV that already records a `cnsTaskID` without checking the cap, because those
tasks are in flight whether or not they fit. The excess is bounded by the tasks the previous process
had in flight, itself at most the cap. It shrinks as those tasks settle, and new submissions wait
meanwhile. A CRV that resumes before seeding takes a slot through `accountRunningTask` only if one is
free; its task is monitored either way.

Slot accounting in `cnsTaskTracker`:

- Slots are keyed by **CR**, not by task, so a CR that loses its task reference cannot leak one.
- A CR that already holds a slot gets it back rather than a second one, so repeated reconciles do
  not consume the cap.
- A slot is taken before submit and released on submit failure. Its capacity returns when a
  `Succeeded` or `Failed` outcome is published; the entry itself is dropped when that outcome is
  consumed. It is **kept**, and counted, across an `Unknown` outcome. Consuming a published outcome
  never takes capacity back.
- A reconcile that reads (uncached) a CRV with `cnsVolumeID` and no `cnsTaskID`, or one that is
  registered or gone, releases any slot and unconsumed result still held for it. This covers a
  checkpoint write that committed but whose response was lost. A result arriving for a CRV that no
  longer holds the task's slot is dropped.
- Task submission and direct task reads use the volume manager's standard 300s operation
  timeout when the caller has none, as does decoding a listview result. A submit timeout is not
  proof that CNS rejected the request; the retry relies on the deterministic name and
  `CnsAlreadyRegisteredFault`, as after a crash before `cnsTaskID` is persisted.

Failure and restart handling:

| Event | Behaviour |
|---|---|
| Syncer restarts with a task running | The CRV still has `cnsTaskID`. The next pass re-subscribes via `AddTask`. A failed subscription or unknown notification triggers a direct read. A confirmed missing task is recovered through CNS lookup, with a replacement submitted only when no registration is found. |
| Crash after submit, before `cnsTaskID` is persisted | The task runs on CNS with no reference. The next pass resubmits, which is safe because CNS answers a repeat registration of the same disk with `CnsAlreadyRegisteredFault`, mapped to success by the shared decoding helpers. The deterministic volume name lets the volume be found by name. |
| `cnsTaskID` patch fails | Keep the reference in the tracker slot; retry persistence without resubmitting. |
| `AddTask` fails after submit | The task is submitted and recorded; only the subscription failed. Not fatal. The safety requeue retries it. |

### 3.6 Deletion with a task in flight

```mermaid
flowchart TD
    D["reconcileDelete"] --> B{"registered=true or<br/>PvcBound=True?"}
    B -->|Yes| REL["Remove finalizer;<br/>PVC and PV deletion own the volume"]
    B -->|No| T{"cnsTaskID set?"}
    T -->|No| N["Check persisted volume result,<br/>bound PV and restore ownership,<br/>then normal cleanup"]
    T -->|Yes| O{"Task finished?"}
    O -->|No| H["Hold finalizer, requeue 10s"]
    O -->|Yes| C["Persist successful result<br/>before releasing task"]
    O -->|"Task missing"| Q["Query CNS by ID or name and cluster"]
    Q -->|"One volume or none"| C
    Q -->|"Error or ambiguous"| H
    C --> N
```

Deletion does not submit a replacement task. When the task is missing, it checkpoints a recovered
volume before the usual PV and ownership checks and cleanup; a confirmed empty lookup permits
deletion to continue. Failed or ambiguous lookups retain the finalizer and restore reservation.

**A bound registration is not undone.** The first check in `reconcileDelete` is
`status.registered || PvcBound=True`. A CRV deleted after its PVC bound but before
`registered=true` (VM-delete protection, quota or CnsVolumeInfo bookkeeping still pending) is
not a half-finished registration: its volume, PV and PVC exist and belong to the workload.
Previously such a CRV was treated as half-finished, so deletion removed the PV and called CNS
`UnregisterVolume` on a disk a live VM and a bound PVC owned. Any fault other than `NotFound`
requeued about once a second; on later passes the PV was gone while `cnsVolumeID` was still set,
so `resolveInFlightTaskForDelete` retried the same cleanup and requeued without logging. The
finalizer was never removed and the Supervisor namespace stayed `Terminating`. The check must stay
ahead of `resolveInFlightTaskForDelete` so later passes cannot reach that retry.

**CNS cleanup during deletion is bounded.** Both cleanup call sites — the persisted-volume path in
`resolveInFlightTaskForDelete` (no PV) and the normal cleanup in `reconcileDelete` — go through
`giveUpOnCleanup`:

| Elapsed since `deletionTimestamp` | Behavior |
|---|---|
| ≤ `cnsCleanupDeadline` (10m) | Log the failure with the elapsed time and deadline, double the per-CR backoff (`growDeleteBackoff`, capped at `MaxBackOffDurationForReconciler`), requeue. No event per retry. |
| > `cnsCleanupDeadline` | Write `status.error` naming the volume ID and stating it may still be registered in CNS and need manual cleanup, emit a Warning event, and release the finalizer. |

Without the backoff, the delete path reused the registration's interval, one second for a CR that
never failed, and re-issued a CNS call every second.

### 3.7 Status publication

The condition and task-ID semantics are in 2.4 and 2.5; this is how the writes are made.

- **One patch per observable change.** `patchCnsRegisterVolumeStatus` builds a JSON **merge**
  patch. Arrays are replaced wholesale under merge-patch semantics, so the `conditions` key carries
  the whole array whenever any condition changes and is omitted when none did. Omitting a key leaves
  the stored value untouched, which is what keeps a write that is only about `registered` or
  `error` from wiping conditions published by an earlier write.
- **`registered`, `error` and `Ready` move together.** `setInstanceSuccess` writes
  `registered=true`, clears `error` and sets `Ready=True` in the same patch, so no observer can see
  one without the others. `setInstanceError` does the same for the failure side: it takes the
  conditions that explain the error as variadic arguments and publishes them in one patch. It stays
  the single funnel for every error path — a second entry point that some paths used instead would
  be one the error-reporting tests no longer cover.
- **The six terminal accessibility checks share one path.** `failVolumeNotAccessible` performs the
  cleanup, decides between `CleanupPending` and the terminal reason, and publishes
  `VolumeAccessible`, `CnsVolumeRegistered` and `Ready` in a single patch, so the sequence cannot
  drift between the call sites.
- **Progress writes are best-effort, the task-ID write is not.** A failed condition publish is
  logged and the in-memory copy rolled back so it still matches the server; the next transition
  publishes again. A failed `cnsTaskID` write is returned to the caller (2.5).
- **Publishing status does not re-trigger the controller.** It filters events with
  `predicate.GenerationChangedPredicate`, and a status-subresource write does not bump
  `metadata.generation`.
- **CRD delivery.** The schema is structural, so an undeclared status field would be silently
  pruned. `conditions`, `cnsTaskID` and `cnsVolumeID` are declared in the embedded CRD, which the syncer applies
  before any controller starts. A unit test asserts the shipped CRD declares them, including the
  `x-kubernetes-list-type: map` keyed by `type` on `conditions`.


### 3.8 Listview registration concurrency

The listview (`pkg/common/cns-lib/volume/listview.go`) is the task-wait mechanism for every CNS
operation in a CSI process: Create, Delete, Attach, Detach, Expand, snapshots, batch attach,
`UpdateVolumeMetadata`, `QueryVolumeAsync`, CnsRegisterVolume and CnsUnregisterVolume, relocate.
Its lock, `viewMu`, orders task registration and removal against replacement of the `ListView`
object, so that no task is added to or removed from a view generation that is being torn down.

`viewMu` is a `viewLock`: a context-aware reader/writer lock on a FIFO weighted semaphore of
`viewLockSharedSlots` (32), fixed, with no environment override.

| Holder | Mode | Why |
|---|---|---|
| `AddTask`, `RemoveTask`, `MarkTaskForDeletion` | shared (1) | Independent per task; must not wait on each other's vCenter round trips. At most 32 talk to vCenter at once. |
| `RemoveTasksMarkedForDeletion`, only when a task is marked | exclusive (32) | Purges from a snapshot of the map, so a shared hold would let an `AddTask` that re-registers a marked task be removed from the view and the map. Tasks are marked only after a failed removal, so this is rare, and with nothing marked it takes no lock. |
| `listenToTaskUpdates` view recreation, and the collector-failure path that reports errors to all pending tasks | exclusive (32) | Waits for in-flight registrations and admits none while pending or held, so the view is never replaced under a caller. The semaphore is FIFO, so a pending exclusive holder is not starved by new shared ones. |

Every wait honors the caller's context, and a caller whose context has already ended never waits.
Each vCenter call, and each timed wait for the lock, is bounded by `listViewCallTimeout` (30s). A
single shared hold can still last up to about twice that: an `Add` that times out is followed,
under the same hold, by a cleanup `Remove` with its own 30s budget (see the failure table below). This has two effects:

- **Slower recovery.** The collector-failure path waits for the lock without a timeout, so it
  drains every holder in flight. Recovery of a dead view can therefore be delayed by up to about
  60s. After that the view is marked not ready, so new registrations and removals release the lock
  at once, and the timed wait of the rebuild that follows is not held up by them.
- **A purge round may be skipped.** The purge of marked tasks waits up to 30s for its exclusive
  hold, so a 60s holder can make it time out. The next periodic run retries. While it is queued,
  new registrations and removals queue behind it.

**Why 32.** By Little's law, holders in use = call rate × hold time. A burst peaks at roughly 30
registrations and removals a second (about 1000 `AddTask` calls within the 51s validation window,
plus about 8 a second from other operations; an estimate from the measured lock rate, not a
per-caller measurement). Without the session check a hold is one round trip, about 28ms, so only
one or two slots are in use at normal vCenter latency, and any bound of about 8 or more makes no
difference there. The bound matters only when vCenter slows down: at 30 calls a second, 32 holders
keep calls flowing up to about 1s per call before callers queue again (8 would start queueing at
about 270ms). Protecting a slow vCenter is left to CNS's own admission limits rather than to this
lock.

Two things bound how much the concurrency helps. govmomi's `soap.NewClient` sets no
`MaxIdleConnsPerHost`, so Go's default of 2 idle connections per host applies: more than 2
concurrent calls open extra TLS connections, which are closed again once idle. The pool is not
changed here; that is follow-up work only if the acceptance run misses its p99 targets. And it is
not known whether vpxd serializes `ListView.modify` on one view object; if it does, the gain comes
from overlapping round trips, which is still enough at one or two holders in use.

`AddTask` and `RemoveTask` no longer read `SessionManager.UserSession` before the `ListView` call.
That check cost a second vCenter round trip under the lock on every registration and added
nothing: an expired session fails the `ListView` call itself, which takes the existing path -- the
view is marked not ready, the listener rebuilds it, and the caller gets the same
`ErrListViewTaskAddition`. The listener's `WaitForUpdatesEx` loop also notices a dead session on its
own. The task map is updated before `ListView.Add`, as before, so an immediate update finds its
channel. A vcsim test logs the session out and checks that `AddTask` and `RemoveTask` fail with it,
mark the view for rebuild, and that the rebuilt view watches tasks again.

**When a failed call invalidates the view.** Rebuilding the view hands `ErrTaskMonitoring` to every
pending task in the process, which with 32 calls in flight and hundreds of watched tasks is a large
blast radius for one failed call. So:

| `ListView.Add` or `Remove` failure | Effect |
|---|---|
| `NotAuthenticated`, `ManagedObjectNotFound` for the view itself, or no SOAP answer (connection refused or reset, TLS, EOF) | The view is marked not ready and the listener rebuilds it. |
| Any other fault | vCenter rejected that one call. Only that call fails. |
| Interrupted by its context (timeout or cancel) | Not evidence that the session or connection is broken; a slow vCenter produces it too. An `Add` may still have been applied, and a task left in the view with no channel would make a later retry of the same task miss its initial update, so the task is removed again. Only if that removal also fails is the view rebuilt. A successful removal does not prove the task is out of the view: vCenter may still be applying the interrupted `Add` and can run the `Remove` first. The task then stays in the view with no channel, and the next retry of that task waits until its caller's timeout. That retry's cleanup `RemoveTask` takes the task out of the view, so the retry after it is reported normally. This is rare and costs one retry of one task, which is accepted rather than rebuilding the view. A `Remove` keeps its task-map entry for a later retry. |

A connection that is dead but not closed shows up as timeouts, not as a transport error. The
listener's `WaitForUpdatesEx` notices it when TCP keepalive fails the long poll, and rebuilds then.

`ErrTaskFailed` now names the fault type, for example `vCenter task failed: The operation is not
allowed in the current state (vim.fault.InvalidState)`, or `(unknown fault)` when vCenter sent
none. The localized message alone does not say which fault it was, and the text reaches CR status
and events. Every caller matches the error with `errors.Is`.

Effect on other operations: the time an operation waits to register or remove its task falls from
up to `listViewCallTimeout` under a burst to about one round trip, and the 30s timeouts that
returned `ErrTaskMonitoring` to callers become rare. View recreation keeps its guarantees, and an
expired session is noticed one call later with the same error.

## 4. SnapService restore across async reconciles

### 4.1 CNAS-12485 contract

The contract below follows the [CNAS-12485 SnapService restore design spec](https://github.com/deepakkinni/vsphere-csi-driver/blob/topic/dk016388/cvi_create_dvi_v1/spec/CNAS-12485/spec.md).

| Contract | Async implementation |
|---|---|
| D2, D3, D5: read the DVI directly; seed on CVI creation; never overwrite an aggregate | Keep `CreateOrUpdateRestoredVolumeInfo` unchanged. No snapshot size, validity or timestamp is added to CRV spec or status. `cnsVolumeID` is only the CNS registration task result. |
| D6, D10: restore finalizer and DPO ownership | Keep the finalizer in the CVI Create. CSI neither writes/deletes DVIs nor removes the SnapService finalizer. |
| D11/D12, §6.1–6.3: explicit annotation, capability and matching DVI | Retain the feature/service gates and namespace/volume identity checks. Missing prerequisites retry with `status.error`; no new task, PV or PVC is created. |
| §6.7: stamped retries continue after DVI removal | Own PV/CVI stamps bypass the precheck. An existing task is monitored without re-submission, then prerequisites are checked again before Kubernetes work if no stamp exists yet. |
| D13/D15, §6.9: first stamp wins | Keep the per-reconcile lock and conditional PV/CVI stamps. A temporary reservation bridges the async gap before a stamp, and does not itself establish ownership. |
| D14, §6.8: CVI owns `SnapshotSizeRestored` | Do not copy it onto CRV or gate registration on it being True. Full sync retains its False-to-True behavior. |
| D16: never mutate another registration's volume | Preserve PV checks before recreation/deletion; check CVI ownership before CNS cleanup, including cleanup of a task that completes during deletion. |
| §6.4/6.5: safe handover and no accounting gap | Continue to use one CVI Create for the seed, finalizer and stamp, followed by the CVI status patch. Unchanged resourceVersion retry rules protect concurrent writers. |
| §10: missing seed after precheck is a warning | A completed unseeded handover reports `RestoreMetadataConfigured=True`; CVI reports `SnapshotSizeRestored=False`. Registration may finish normally. |

`RestoreValidated` is mirrored between `SpecValidated` and `CnsVolumeRegistered`.
`RestoreMetadataConfigured` is mirrored after `VMDeleteProtectionConfigured`. Both are lazy,
observational conditions. Existing CRs without them remain valid. `registered=true` and
`Ready=True` are still the only completion publication, after quota bookkeeping.

### 4.2 Reservation lifecycle

The existing in-memory restore lock is still acquired before the ownership check and released
on every reconcile exit. The single leader additionally persists
`cns.vmware.com/restore-volume-id=<volume UUID>` on the CR, after validation and task-cap admission,
before submitting CNS work. While holding the lock, a competing unstamped restore lists matching
CRs through the API reader with a server-side label selector. This is across namespaces because
a Supervisor's vCenter volume ID is global. No PVC/PV informer or DVI write is added.

A pending reservation means **wait**, not **not processed**. Completed and not-processed CRs do
not reserve work. Terminating CRs do reserve it until their finalizers settle outstanding tasks
and cleanup. A definitive task failure or successful CNS cleanup releases the reservation so
another attempt can proceed if no stamp exists. Read/write errors retain the reservation rather
than allowing overlapping operations. Reservations survive restart and PV recreation without
holding a worker or an in-memory mutex across reconciles.

The first live PV/CVI stamp remains authoritative. Once another CR owns that stamp, retain
CNAS-12485's not-processed marker, final status error and no-retry behavior. Ownership metadata
is not inferred from conditions. Ordinary unannotated registrations remain outside this restore
serialization, as explicitly scoped in CNAS-12485 §6.9.

### 4.3 Handover and deletion

After binding and VM-delete-protection configuration, invoke the existing handover helper.
The quota is charged once before the handover, after checking that the PV is live and the CVI is not
terminating. A missing/deleting PV or a terminating CVI retries without quota writes; a DVI API error
or failed CVI write retries without charging again. None of them publishes success. An unseeded warning outcome completes the handover. Repeating a
handover never overwrites an existing snapshot aggregate or resets the CVI condition after DPO
has removed its DVI. Full-sync recovery is unchanged.

Deletion re-establishes monitoring of an outstanding task after restart. An inconclusive task state
keeps the finalizer, task reference and reservation. A confirmed missing task is resolved by the
scoped CNS lookup described in 3.4. A successful result is persisted before any cleanup.
Existing PVs go through bound/ownership checks before CNS cleanup; a missing PV also requires
checking CVI ownership. A task result must never cause another registration's CNS volume to be
untagged before those checks.

### 4.4 Validation

Retain and run all tests introduced by PR #4402: CVI/DVI service and schema tests, registration
precheck/ownership/stamp/handover tests, full-sync restore tests, DVI activation/accounting/scope
tests, CRD installation tests, and WCP regression tests. Add async coverage for:

- competing CRs across requeue/restart before any PV exists; a reservation waits and a stamp rejects;
- failed attempts releasing reservations, with unknown tasks retaining theirs;
- task success persisted before releasing its result, and retries after persistence failure;
- restart after success without resubmission during bind/finalization;
- handover failure and warning-only completion, Ready mirroring and stable transition times;
- delete with an unknown task, and a completed task whose PV belongs to another restore;
- stale execution writes conflicting, and the embedded schema preserving successful volume IDs.
