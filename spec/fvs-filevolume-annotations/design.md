# FileVolume annotations: the created-by marker and propagation from PVCs

Status: In review
Scope: Supervisor CSI (WCP flavor) and its admission webhook, PVCSI (guest flavor), and the CSI syncer of both

## 1. Summary

The vSAN File Volume Service (FVS) provisions a file volume for each `FileVolume` CR
(`fvs.vcf.broadcom.com/v1alpha1`). The Supervisor CSI driver creates one for every PVC that uses an
FVS storage class. This design adds two things to that CR:

- **A created-by marker.** The driver sets `fvs.vcf.broadcom.com/created-by: csi` when it creates a
  FileVolume. FVS uses it to allow snapshots of the volume to be managed only through CSI.
- **User annotations.** `fvs.vcf.broadcom.com/*` annotations on a VKS PVC are copied to the
  Supervisor PVC, and from there to the FileVolume. Later changes are copied too. The PVC in the VKS
  cluster is the only place where users set them: the Supervisor webhook rejects such changes on a
  Supervisor PVC.

## 2. Goals and non-goals

Goals:

- Every FileVolume created by CSI has the created-by marker from its first version onwards.
- Annotations with the FVS prefix that are added, changed or removed on a PVC in a VKS cluster reach the
  FileVolume.
- Users cannot add, change or remove annotations with the FVS prefix on a Supervisor PVC.
- The driver never changes or removes annotations that FVS set on the FileVolume.

Non-goals:

- FVS annotations for PVCs that users create directly on the Supervisor. Their FileVolumes get only the
  created-by marker.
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

The Supervisor PVC is in a namespace that users can access, so they could edit it directly.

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

### 5.1 Rules

1. **Scope.** Only keys that start with `fvs.vcf.broadcom.com/` are copied, and only for FVS volumes.
2. **created-by is reserved.** It is never copied, changed or removed.
3. **The Supervisor PVC mirrors the VKS PVC.** Keys that are not on the VKS PVC are removed. This is safe
   because only the CSI driver can set them there (section 5.2).
4. **On the FileVolume, the driver manages only the keys that it set.** FVS can set annotations with the
   same prefix on the FileVolume, and the driver leaves those alone. If the PVC has the same key with a
   different value, the FileVolume keeps its value and the driver logs a warning.

For rule 4, the driver uses the ownership that the API server already tracks for every object in
`metadata.managedFields`. The driver writes the annotations with the field manager name `vsphere-csi`. A
key belongs to the driver as long as that manager was the last to set it. A key that FVS changes belongs
to FVS from then on.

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
---
# FileVolume, written by Supervisor CSI
metadata:
  annotations:
    fvs.vcf.broadcom.com/created-by: csi
    fvs.vcf.broadcom.com/example: a
```

### 5.2 Protection of the Supervisor PVC

The Supervisor validating webhook rejects a request that creates a PVC with `fvs.vcf.broadcom.com/*`
annotations, or that adds, changes or removes one on an existing PVC. This includes created-by. Only two
kinds of callers are exempt:

- The Supervisor CSI driver: service accounts in the `vmware-system-csi` namespace.
- PVCSI of a VKS cluster: the service account `<cluster name>-pvcsi`, if a VSphereCluster with that name
  exists in the same namespace. The webhook already uses this check for `CnsFileAccessConfig`.

Requests that leave these annotations unchanged, and deletes, are not affected. The check covers all
Supervisor PVCs, whatever their storage class.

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
- **Remove.** The key is no longer on the VKS PVC, so it is removed from the Supervisor PVC. It is then
  removed from the FileVolume, if the driver set it there.
- **Edit on the Supervisor PVC.** The webhook rejects it.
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

The webhook check is `validatePVCAnnotationsForFVS` in `pkg/syncer/admissionhandler`.

All propagation to an existing object goes through `common.PropagateFVSAnnotationsToPVC` or
`common.PropagateFVSAnnotationsToFileVolume`.

- `pvcUpdated` returns early when the labels are unchanged. The annotation step runs before that check,
  because an annotation edit does not change labels.
- The syncer makes no API call for an update that leaves the propagated annotations unchanged, unless
  the PVC has just become Bound.
- All later writes are merge patches that contain only the changed annotations and the resource version
  that was read. On a conflict, the target and the PVC are read again. Without this, full sync and an
  update event could revert each other's changes, or a change by FVS. Nothing is written when the target
  already matches.
- The Create call and the patches of a FileVolume must use the same field manager name,
  `common.FileVolumeFieldOwner`. If the name changes, the driver no longer recognizes the annotations that
  it set before.

## 8. Failure handling

| Case | Behavior |
|---|---|
| `CreateVolume` cannot read the PVC | The call fails before the target object is created, and the provisioner retries |
| The Supervisor PVC was deleted and recreated with the same name | Its UID differs from the one in the request, so `CreateVolume` fails and no FileVolume is created |
| A retried `CreateVolume` cannot update the annotations of an existing target | It is logged and the call continues. The next retry, or the syncer once the PVC is Bound, tries again |
| A patch fails, or an update event is missed | The error is logged where there is one, and the next full sync repairs the target |
| One volume fails in full sync | It is logged, and full sync continues with the others |
| The PVC of a PV was recreated | The UID in the PV's `claimRef` differs, so full sync skips it |
| FVS sets or changes a key that is also on the PVC | The FileVolume keeps the value from FVS and a warning is logged. If FVS later removes the key, the next full sync copies the PVC's value |
| The webhook cannot check whether the caller is PVCSI | The request is rejected, and PVCSI retries |

## 9. Feature gating and RBAC

There is no new feature gate. The Supervisor code runs only when the `supports_vsan_fileservice`
capability is enabled. This includes the webhook check. The guest code also needs the vSAN file volume
service PVCSI feature state.

There are no RBAC changes. The Supervisor driver can already read PVCs and create, update and patch
`filevolumes`. PVCSI already creates and patches Supervisor PVCs. The webhook is already registered for
creating and updating PVCs, so its configuration does not change.

FVS has not been released, so there are no existing FileVolumes to update.

## 10. Options considered

- **A FileVolume spec field instead of the created-by annotation.** CRD validation could then enforce
  immutability without a webhook. The annotation was agreed with the FVS team and leaves the spec
  unchanged.
- **An exact mirror on the FileVolume.** This is simpler, but it would remove annotations with the same
  prefix that FVS sets there.
- **A driver annotation that lists the copied keys.** It would do the same as `managedFields`, but it is
  visible to users on both objects, and confusing.
- **Letting users set the annotations on the Supervisor PVC.** For a VKS volume, the same setting would
  then have two sources that can disagree.
- **Copying at creation only.** This needs no syncer changes, but users could not change a setting on
  an existing volume.

## 11. Tests

Unit tests cover:

- The propagation rules, including that a second pass changes nothing.
- Ownership on the FileVolume: keys that the driver set at creation or later, and keys that FVS set or
  changed.
- The webhook: create, add, change and remove by a user, by both CSI drivers, and by an account that only
  looks like PVCSI. Also the capability being disabled.
- `CreateVolume` on both hops: which annotations are copied, that created-by cannot be overridden, and
  that no FileVolume is created when the PVC is missing or was recreated.
- Volume expansion keeping the annotations.
- A retried `CreateVolume` on both hops picking up a changed annotation.
- Concurrent propagation to the same target.
- Update events on both hops: add, remove, the change to Bound, feature disabled, and other volumes.
- Full sync: repairing a missed update, continuing after a failure, and skipping recreated PVCs.

On a testbed with FVS, check the annotations on all three objects after creating a VKS PVC, changing
an annotation, removing it, and expanding the volume. Check that a user cannot edit the annotations on
the Supervisor PVC.

## 12. Open items

1. **User-controlled keys.** Anyone who can edit a PVC in a VKS cluster can set any
   `fvs.vcf.broadcom.com/*` annotation except created-by on the FileVolume, unless FVS has already set
   it. FVS must not trust such keys for internal decisions, or must provide a list of keys that the
   driver should not copy.
2. **FVS admission.** The FileVolume webhook must reject changes to created-by only, and allow changes
   to other annotations.
3. **Snapshots.** Once FVS enforces the created-by marker, users have no way to take snapshots of these
   volumes until CSI snapshots support them.
