# FileVolume annotations: the created-by marker and propagation from PVCs

Status: In review
Scope: Supervisor CSI (WCP flavor), PVCSI (guest flavor) and the CSI syncer of both

## 1. Summary

The vSAN File Volume Service (FVS) provisions a file volume for each `FileVolume` CR
(`fvs.vcf.broadcom.com/v1alpha1`). The Supervisor CSI driver creates one for every PVC that uses an
FVS storage class. This design adds two things to that CR:

- **A created-by marker.** The driver sets `fvs.vcf.broadcom.com/created-by: csi` when it creates a
  FileVolume. FVS uses it to allow snapshots of the volume to be managed only through CSI.
- **User annotations.** `fvs.vcf.broadcom.com/*` annotations on a VKS PVC are copied to the
  Supervisor PVC, and from there to the FileVolume. Later changes are copied too.

## 2. Goals and non-goals

Goals:

- Every FileVolume created by CSI has the created-by marker from its first version onwards.
- Annotations with the FVS prefix that are added, changed or removed on a PVC reach the FileVolume,
  whether the PVC is in a VKS cluster or directly on the Supervisor.
- The driver never changes or removes annotations that FVS set on the FileVolume.

Non-goals:

- CSI snapshots of FVS volumes. They are separate, later work.
- Copying annotations back from the FileVolume to the PVC.
- Interpreting or validating the copied annotations. That is up to FVS.
- Block volumes and legacy vSAN file service volumes.

## 3. Background

A VKS volume is represented by three objects. Each is written by a different component:

| Object | Cluster | Created by | Name |
|---|---|---|---|
| PVC | VKS | User | Chosen by the user |
| Supervisor PVC | Supervisor, VKS cluster namespace | PVCSI `CreateVolume` | `<cluster UID>-<guest PVC UID>` |
| FileVolume | Supervisor, FVS instance namespace | Supervisor CSI `CreateVolume` | Supervisor PVC UID |

The PV in the VKS cluster has the Supervisor PVC name as its volume handle. The Supervisor PV has
`fv:<instance namespace>:<FileVolume name>`. The syncer uses these handles to find the next object.

A PVC created directly on the Supervisor has only the last two objects.

## 4. The created-by contract

| | |
|---|---|
| Key | `fvs.vcf.broadcom.com/created-by` |
| Value | `csi` |
| Set by | Supervisor CSI, on every FileVolume, in the initial Create call |
| Changed | Never |
| Absent | Not created by CSI: clients of the file volume manage its snapshots |

The key and value are the constants `AnnotationCreatedBy` and `CreatedByCSI` in
`pkg/apis/filevolume/v1alpha1`.

CSI relies on FVS to reject other values and any later change to the annotation. On its side, the
driver keeps to the contract in two ways:

- Propagation (section 5) skips this key, so a value that a user puts on a PVC has no effect.
- Volume expansion updates only `spec.size` on the object it read, so annotations are kept.

## 5. Annotation propagation

The same rules apply to both hops, VKS PVC to Supervisor PVC and Supervisor PVC to FileVolume. They
are implemented once, in `common.SyncFVSAnnotations`.

1. **Scope.** Only keys that start with `fvs.vcf.broadcom.com/` are copied, and only for FVS volumes.
2. **created-by is reserved.** It is never copied, changed or removed.
3. **Only propagated keys are managed.** The target lists the keys that were copied to it in the
   annotation `csi.vsphere.volume/propagated-fvs-annotations`, sorted and separated by commas. Only
   keys in that list are updated or removed.
4. **Conflicts keep the target's value.** If the target already has a key that was not copied to it,
   the key is skipped. If the values differ, the driver logs a warning.

Rule 3 is needed because FVS can set annotations with the same prefix on the FileVolume. Without a
record, the driver could not tell a key that the user removed from the PVC apart from a key that FVS
added.

Example, with a user annotation `fvs.vcf.broadcom.com/example: a`:

```yaml
# VKS PVC, written by the user
metadata:
  annotations:
    fvs.vcf.broadcom.com/example: a
---
# Supervisor PVC, written by PVCSI (other annotations omitted)
metadata:
  annotations:
    fvs.vcf.broadcom.com/example: a
    csi.vsphere.volume/propagated-fvs-annotations: fvs.vcf.broadcom.com/example
---
# FileVolume, written by Supervisor CSI
metadata:
  annotations:
    fvs.vcf.broadcom.com/created-by: csi
    fvs.vcf.broadcom.com/example: a
    csi.vsphere.volume/propagated-fvs-annotations: fvs.vcf.broadcom.com/example
```

The record itself does not have the FVS prefix, so it is not copied from the Supervisor PVC to the
FileVolume. Each target has its own.

## 6. Workflows

```mermaid
sequenceDiagram
    actor User
    participant G as VKS PVC
    participant P as PVCSI
    participant S as Supervisor PVC
    participant W as Supervisor CSI
    participant F as FileVolume

    Note over User,F: Create
    User->>G: Create with FVS annotations
    P->>G: CreateVolume reads the PVC
    P->>S: Create with the annotations
    W->>S: CreateVolume reads the PVC
    W->>F: Create with the annotations and created-by

    Note over User,F: Change or remove
    User->>G: Edit annotations
    G-->>P: Update event (syncer)
    P->>S: Patch annotations
    S-->>W: Update event (syncer)
    W->>F: Patch annotations
```

- **Create.** The annotations are part of the initial Create on both hops, so FVS sees them when it
  first reconciles the FileVolume.
- **Change.** Each syncer handles one hop. The patch to the Supervisor PVC produces the update event
  that triggers the second hop.
- **Remove.** The key is in the target's record but no longer on the source, so it is removed from the
  target and from the record.
- **Edit during provisioning.** `CreateVolume` may already have read the PVC, and update events of an
  unbound PVC are ignored. A retried `CreateVolume` therefore updates the annotations of a Supervisor
  PVC or FileVolume that an earlier call created. This lets a user correct an annotation that keeps the
  volume from becoming ready. The syncer also compares the annotations when the PVC becomes Bound.

## 7. Implementation

| Path | VKS PVC to Supervisor PVC | Supervisor PVC to FileVolume |
|---|---|---|
| Creation | `CreateVolume` in `pkg/csi/service/wcpguest/controller.go` | `createFileVolumeViaFVS` in `pkg/csi/service/wcp/fvs_filevolume.go` |
| Update event | `pvcUpdated`, which calls `syncFVSAnnotationsOnPVCUpdate` in `pkg/syncer/fvs_annotations.go` | Same |
| Full sync | `reconcileGuestFVSAnnotations`, called from `setGuestClusterDetailsOnSupervisorPVC` | `reconcileFVSAnnotations`, called from `CsiFullSync` |

All writes to an existing object go through `common.PropagateFVSAnnotationsToPVC` or
`common.PropagateFVSAnnotationsToFileVolume`.

- `pvcUpdated` returns early when the labels are unchanged. The annotation step runs before that check,
  because an annotation edit does not change labels.
- The syncer makes no API call for an update that leaves the propagated annotations unchanged, unless
  the PVC has just become Bound.
- All later writes are merge patches that contain only the changed annotations and the resource version
  that was read. On a conflict, the target and the PVC are read again. Without this, full sync and an
  update event could overwrite each other's record of propagated keys, and a key missing from the record
  can no longer be changed or removed. Nothing is written when the target already matches.

## 8. Failure handling

| Case | Behavior |
|---|---|
| `CreateVolume` cannot read the PVC | The call fails before the target object is created, and the provisioner retries |
| The Supervisor PVC was deleted and recreated with the same name | Its UID differs from the one in the request, so `CreateVolume` fails and no FileVolume is created |
| A retried `CreateVolume` cannot update the annotations of an existing target | It is logged and the call continues. The next retry, or the syncer once the PVC is Bound, tries again |
| A patch fails, or an update event is missed | The error is logged where there is one, and the next full sync repairs the target |
| One volume fails in full sync | It is logged, and full sync continues with the others |
| The PVC of a PV was recreated | The UID in the PV's `claimRef` differs, so full sync skips it |
| Conflicting key on the target | The target's value is kept and a warning is logged. If the key is later removed from the target, the next full sync copies the PVC's value |
| A propagated key is changed or removed directly on the target | The next full sync restores the PVC's value |

## 9. Feature gating and RBAC

There is no new feature gate. The Supervisor code runs only when the `supports_vsan_fileservice`
capability is enabled. The guest code also needs the vSAN file volume service PVCSI feature state.

There are no RBAC changes. The Supervisor driver can already read PVCs and create, update and patch
`filevolumes`. PVCSI already creates and patches Supervisor PVCs.

FVS has not been released, so there are no existing FileVolumes to update.

## 10. Options considered

- **A FileVolume spec field instead of the created-by annotation.** CRD validation could then enforce
  immutability without a webhook. The annotation was agreed with the FVS team and leaves the spec
  unchanged.
- **An exact mirror without a record of propagated keys.** This is simpler, but it would remove
  annotations with the same prefix that FVS sets on the FileVolume.
- **Copying at creation only.** This needs no syncer changes, but users could not change a setting on
  an existing volume.

## 11. Tests

Unit tests cover:

- The propagation rules, including that a second pass changes nothing.
- `CreateVolume` on both hops: which annotations are copied, that created-by cannot be overridden, and
  that no FileVolume is created when the PVC is missing or was recreated.
- Volume expansion keeping the annotations.
- A retried `CreateVolume` on both hops picking up a changed annotation.
- Concurrent propagation to the same target.
- Update events on both hops: add, remove, the change to Bound, feature disabled, and other volumes.
- Full sync: repairing a missed update, continuing after a failure, and skipping recreated PVCs.

On a testbed with FVS, check the annotations on all three objects after creating a VKS PVC, changing
an annotation, removing it, and expanding the volume.

## 12. Open items

1. **User-controlled keys.** Anyone who can edit a PVC can set any `fvs.vcf.broadcom.com/*` annotation
   except created-by on the FileVolume. FVS must not trust such keys for internal decisions, or must
   provide a list of keys that the driver should not copy.
2. **FVS admission.** The FileVolume webhook must reject changes to created-by only, and allow changes
   to other annotations.
3. **Snapshots.** Once FVS enforces the created-by marker, users have no way to take snapshots of these
   volumes until CSI snapshots support them.
