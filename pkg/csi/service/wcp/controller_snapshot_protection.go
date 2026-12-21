/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package wcp

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

// isSnapshotProtectionOn reports whether attached-disk snapshot protection is active for CreateSnapshot.
// The capability alone is not enough: the protection relies on the attach-state backfill and the attach
// annotations, which exist only when batch attach (the shared disk FSS) is on too.
func isSnapshotProtectionOn(ctx context.Context) bool {
	return isAttachedDiskSnapshotProtectionEnabled &&
		commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SharedDiskFss)
}

// resolveSnapshotSourcePVC returns the PVC that owns volumeID, read from the API server.
//
// The PVC is read from the API server rather than the informer cache so that its resourceVersion is
// current for a later conditional write. The volume ID to PVC map is only a hint: it can still hold a
// deleted PVC whose name has been reused, so the PVC's PV must name this volume and this PVC as its claim.
//
// Every failure returns codes.Unavailable. Nothing has been written at this point, so the caller can
// safely retry.
func (c *controller) resolveSnapshotSourcePVC(ctx context.Context, volumeID string) (
	*v1.PersistentVolumeClaim, error) {
	log := logger.GetLogger(ctx)

	pvcName, pvcNamespace, ok := commonco.ContainerOrchestratorUtility.GetPVCNameFromCSIVolumeID(volumeID)
	if !ok {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"no PVC is known for volume %q yet, retry later", volumeID)
	}

	pvc, err := c.k8sClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
				"PVC %s/%s of volume %q was not found, retry later", pvcNamespace, pvcName, volumeID)
		}
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"failed to get PVC %s/%s of volume %q: %v", pvcNamespace, pvcName, volumeID, err)
	}

	pvName := pvc.Spec.VolumeName
	if pvName == "" {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"PVC %s/%s of volume %q is not bound to a PV yet, retry later", pvcNamespace, pvcName, volumeID)
	}

	pv, err := c.k8sClient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"failed to get PV %q of PVC %s/%s for volume %q: %v", pvName, pvcNamespace, pvcName, volumeID, err)
	}

	if pv.Spec.CSI == nil || !common.SameVolumeID(pv.Spec.CSI.VolumeHandle, volumeID) {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"PV %q of PVC %s/%s does not belong to volume %q, the PVC name was probably reused, retry later",
			pvName, pvcNamespace, pvcName, volumeID)
	}

	claim := pv.Spec.ClaimRef
	if claim == nil || claim.Namespace != pvc.Namespace || claim.Name != pvc.Name || claim.UID != pvc.UID {
		return nil, logger.LogNewErrorCodef(log, codes.Unavailable,
			"PV %q of volume %q is not claimed by PVC %s/%s (uid %s), retry later",
			pvName, volumeID, pvcNamespace, pvcName, pvc.UID)
	}

	log.Infof("Resolved volume %q to PVC %s/%s through PV %q at resourceVersion %s",
		volumeID, pvcNamespace, pvcName, pvName, pvc.ResourceVersion)
	return pvc, nil
}

// snapshotAdmission carries what CreateSnapshot needs to admit one snapshot of a PVC-backed volume.
type snapshotAdmission struct {
	volumeID string
	// markerKey is the PVC annotation key that records that this snapshot is admitted.
	markerKey string
	// pvc is the PVC resolved for the volume, read from the API server.
	pvc *v1.PersistentVolumeClaim
	// backfillDone is read once per request, so the early check and the conditional write agree.
	backfillDone bool
}

// isBackfillDone reports whether the attach-state backfill has finished. Without a reader it reports
// false, which is the safe side: PVCs that the backfill has not reached are held back.
func (c *controller) isBackfillDone(ctx context.Context) bool {
	return c.backfillDone != nil && c.backfillDone.IsDone(ctx)
}

// snapshotMarkerKey returns the PVC annotation key that marks the snapshot of this request as admitted.
// The external-snapshotter passes the VolumeSnapshotContent name when --extra-create-metadata is set, so a
// missing name is a deployment error and not something a retry can fix.
func snapshotMarkerKey(ctx context.Context, req *csi.CreateSnapshotRequest) (string, error) {
	log := logger.GetLogger(ctx)
	vscName := req.GetParameters()[common.VolumeSnapshotContentNameKey]
	if vscName == "" {
		return "", logger.LogNewErrorCodef(log, codes.Internal,
			"parameter %q is missing from the CreateSnapshot request, "+
				"the external-snapshotter must run with --extra-create-metadata", common.VolumeSnapshotContentNameKey)
	}
	key, err := attachintent.SnapshottingKey(vscName)
	if err != nil {
		return "", logger.LogNewErrorCodef(log, codes.Internal,
			"failed to build the snapshot marker key for %q: %v", vscName, err)
	}
	return key, nil
}

// beginSnapshotAdmission resolves the PVC of the volume and runs the read-only part of the admission
// check, so that a snapshot that cannot be admitted is turned away before any CNS query is made.
// Nothing is written.
func (c *controller) beginSnapshotAdmission(ctx context.Context, req *csi.CreateSnapshotRequest,
	volumeID string) (*snapshotAdmission, error) {
	markerKey, err := snapshotMarkerKey(ctx, req)
	if err != nil {
		return nil, err
	}
	pvc, err := c.resolveSnapshotSourcePVC(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	admission := &snapshotAdmission{
		volumeID:     volumeID,
		markerKey:    markerKey,
		pvc:          pvc,
		backfillDone: c.isBackfillDone(ctx),
	}
	if err := admission.check(ctx, pvc); err != nil {
		return nil, err
	}
	return admission, nil
}

// check decides from the annotations of pvc whether the snapshot may be admitted. A snapshot whose marker
// is already on the PVC passed this check when the marker was written, so it is not checked again: later
// attaches that are blocked by the marker must not turn a retry of an admitted snapshot into a rejection.
func (a *snapshotAdmission) check(ctx context.Context, pvc *v1.PersistentVolumeClaim) error {
	log := logger.GetLogger(ctx)
	if _, ok := pvc.Annotations[a.markerKey]; ok {
		log.Infof("Snapshot marker %q is already on PVC %s/%s, this is a retry of an admitted snapshot",
			a.markerKey, pvc.Namespace, pvc.Name)
		return nil
	}
	decision := attachintent.Decide(pvc.Annotations, a.backfillDone)
	log.Infof("Snapshot admission decision for volume %q on PVC %s/%s at resourceVersion %s: %s",
		a.volumeID, pvc.Namespace, pvc.Name, pvc.ResourceVersion, decision)
	switch decision {
	case attachintent.Reject:
		return logger.LogNewErrorCodef(log, codes.FailedPrecondition,
			"cannot snapshot volume %q: PVC %s/%s is attached in a dependent disk mode (%s). "+
				"Detach the disk from the VM, or attach it in an independent disk mode, and try again",
			a.volumeID, pvc.Namespace, pvc.Name, strings.Join(blockingAttachmentKeys(pvc.Annotations), ", "))
	case attachintent.Unavailable:
		return logger.LogNewErrorCodef(log, codes.Unavailable,
			"the attach state of PVC %s/%s is not known yet (an attachment has no disk mode, or the "+
				"attach-state backfill has not reached the PVC), retry later", pvc.Namespace, pvc.Name)
	}
	return nil
}

// blockingAttachmentKeys returns the sorted annotation keys of the attachments that block a snapshot.
func blockingAttachmentKeys(annotations map[string]string) []string {
	var keys []string
	for key, value := range annotations {
		isAttachment := strings.HasPrefix(key, attachintent.UsedByVMPrefix) ||
			strings.HasPrefix(key, attachintent.UsedByLegacyPrefix)
		if isAttachment && attachintent.IsBlocking(value) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

// admit writes the snapshot marker on the PVC, which records that the snapshot is admitted and may be
// running in CNS. The write is conditional on the resourceVersion that was read, and the check runs again
// on every fresh read: if an attach wrote its key first, the write conflicts, the check sees that key and
// rejects the snapshot with nothing written. After the bounded number of conflicts the snapshot is
// aborted so that the external-snapshotter retries it.
func (a *snapshotAdmission) admit(ctx context.Context, k8sClient clientset.Interface) error {
	log := logger.GetLogger(ctx)
	if _, ok := a.pvc.Annotations[a.markerKey]; ok {
		log.Infof("Snapshot marker %q is already on PVC %s/%s, not writing it again",
			a.markerKey, a.pvc.Namespace, a.pvc.Name)
		return nil
	}
	check := func(ctx context.Context, pvc *v1.PersistentVolumeClaim) (k8s.PVCAnnotationPatch, error) {
		// A new PVC under the same name is not the PVC that was resolved and verified.
		if pvc.UID != a.pvc.UID {
			return k8s.PVCAnnotationPatch{}, logger.LogNewErrorCodef(log, codes.Unavailable,
				"PVC %s/%s changed from uid %s to %s while the snapshot was being admitted, retry later",
				pvc.Namespace, pvc.Name, a.pvc.UID, pvc.UID)
		}
		if err := a.check(ctx, pvc); err != nil {
			return k8s.PVCAnnotationPatch{}, err
		}
		if _, ok := pvc.Annotations[a.markerKey]; ok {
			return k8s.PVCAnnotationPatch{}, nil
		}
		return k8s.PVCAnnotationPatch{Set: map[string]string{a.markerKey: ""}}, nil
	}
	pvc, err := k8s.ConditionallyPatchPVCAnnotations(ctx, k8sClient, a.pvc.Namespace, a.pvc.Name, check)
	if err != nil {
		// Errors from the check already carry a gRPC code.
		if _, isStatus := status.FromError(err); isStatus {
			return err
		}
		if apierrors.IsConflict(err) {
			return logger.LogNewErrorCodef(log, codes.Aborted,
				"PVC %s/%s kept changing while the snapshot was being admitted, retry later: %v",
				a.pvc.Namespace, a.pvc.Name, err)
		}
		return logger.LogNewErrorCodef(log, codes.Unavailable,
			"failed to write the snapshot marker %q on PVC %s/%s: %v", a.markerKey, a.pvc.Namespace, a.pvc.Name, err)
	}
	log.Infof("Snapshot of volume %q is admitted: marker %q is on PVC %s/%s at resourceVersion %s",
		a.volumeID, a.markerKey, pvc.Namespace, pvc.Name, pvc.ResourceVersion)
	return nil
}

// isAlreadyAdmitted reports whether the PVC resolved for this request already carries this snapshot's marker,
// which means the request is a retry of a snapshot that was admitted earlier.
func (a *snapshotAdmission) isAlreadyAdmitted() bool {
	_, ok := a.pvc.Annotations[a.markerKey]
	return ok
}

// createSnapshotFailureCode returns the gRPC code for a failed CNS CreateSnapshot call.
//
// With protection off it is codes.Internal, as it always was. With protection on, the snapshot marker may be
// on the PVC, and the external-snapshotter treats a final code as the end of the snapshot: it drops its
// being-created annotation, which makes the marker look stale to the attach controller while the CNS task may
// still be running. So only a CreateSnapshot task that is known to have failed gets a final code, and every
// other failure gets the code of snapshotStepFailureCode.
func createSnapshotFailureCode(ctx context.Context, protectionOn bool, err error) codes.Code {
	if protectionOn && errors.Is(err, cnsvolume.ErrTaskFailed) {
		logger.GetLogger(ctx).Infof("CreateSnapshot failure is final, the CNS CreateSnapshot task is known to "+
			"have failed: %v", err)
		return codes.Internal
	}
	return snapshotStepFailureCode(ctx, protectionOn, err)
}

// snapshotStepFailureCode returns the gRPC code for a failed CreateSnapshot step other than the CNS
// CreateSnapshot call, such as a query or a CNSVolumeInfo update.
//
// With protection off it is codes.Internal, as it always was. With protection on it is never final, because the
// marker of an earlier attempt may be on the PVC while its CNS task is still running. A failed CNS query task
// carries cnsvolume.ErrTaskFailed too, but that says nothing about the snapshot, so it is not treated as final.
// A deadline gets codes.DeadlineExceeded, and every other failure gets codes.Unavailable.
func snapshotStepFailureCode(ctx context.Context, protectionOn bool, err error) codes.Code {
	log := logger.GetLogger(ctx)
	if !protectionOn {
		return codes.Internal
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		log.Infof("CreateSnapshot failure is not final, the deadline was exceeded and the CNS task may still "+
			"be running: %v", err)
		return codes.DeadlineExceeded
	}
	log.Infof("CreateSnapshot failure is not final, the CNS task may still be running: %v", err)
	return codes.Unavailable
}

// createSnapshotCallError logs and returns a gRPC error for a failed CNS CreateSnapshot call, with the code
// chosen by createSnapshotFailureCode from cause. The message is built from format and args.
func createSnapshotCallError(ctx context.Context, protectionOn bool, cause error, format string,
	args ...interface{}) error {
	return logger.LogNewErrorCodef(logger.GetLogger(ctx), createSnapshotFailureCode(ctx, protectionOn, cause),
		format, args...)
}

// snapshotStepError logs and returns a gRPC error for a failed CreateSnapshot step other than the CNS
// CreateSnapshot call, with the code chosen by snapshotStepFailureCode from cause.
func snapshotStepError(ctx context.Context, protectionOn bool, cause error, format string,
	args ...interface{}) error {
	return logger.LogNewErrorCodef(logger.GetLogger(ctx), snapshotStepFailureCode(ctx, protectionOn, cause),
		format, args...)
}

// checkSnapshotLimit rejects the snapshot when the volume already has as many snapshots as the namespace
// allows. A failed query is not final while protection is on, because a retry of an admitted snapshot passes
// through here.
//
// A retry whose snapshot already exists is not checked: the snapshot was counted when it was created, and
// counting it again would reject the retry of a snapshot that succeeded but whose result was lost. With FCD
// transaction support the snapshot ID is derived from the request name, so the snapshot is found in the list.
// Without it CNS picks a random ID, nothing matches, and the limit is checked as before.
func (c *controller) checkSnapshotLimit(ctx context.Context, volumeID, snapshotName, namespace string, limit int,
	protectionOn bool) error {
	log := logger.GetLogger(ctx)
	snapshotList, _, err := common.QueryVolumeSnapshotsByVolumeID(ctx, c.manager.VolumeManager, volumeID,
		common.QuerySnapshotLimit)
	if err != nil {
		return snapshotStepError(ctx, protectionOn, err,
			"failed to query snapshots for volume %q: %v", volumeID, err)
	}
	if ownID, ok := derivedCSISnapshotID(volumeID, snapshotName); ok {
		for _, snapshot := range snapshotList {
			if snapshot.SnapshotId == ownID {
				log.Infof("Snapshot %q of volume %q already exists, skipping the snapshot limit check",
					ownID, volumeID)
				return nil
			}
		}
	}
	currentSnapshotCount := len(snapshotList)
	if currentSnapshotCount >= limit {
		return logger.LogNewErrorCodef(log, codes.FailedPrecondition,
			"the number of snapshots (%d) on the source volume %s has reached or exceeded "+
				"the configured maximum (%d) for namespace %s",
			currentSnapshotCount, volumeID, limit, namespace)
	}
	log.Infof("Current snapshot count for volume %q is %d, within limit of %d",
		volumeID, currentSnapshotCount, limit)
	return nil
}

// derivedCSISnapshotID returns the CSI snapshot ID that a snapshot created with FCD transaction support gets
// for the request name snapshotName: the CNS snapshot ID is the request name without its "snapshot-" prefix.
// It returns false when the name does not have that prefix.
func derivedCSISnapshotID(volumeID, snapshotName string) (string, bool) {
	cnsSnapshotID, ok := strings.CutPrefix(snapshotName, "snapshot-")
	if !ok || cnsSnapshotID == "" {
		return "", false
	}
	return volumeID + common.VSphereCSISnapshotIdDelimiter + cnsSnapshotID, true
}

// markerRemoveTimeout bounds the removal of a snapshot marker, which runs detached from the request context.
const markerRemoveTimeout = 30 * time.Second

// removeMarker removes this snapshot's marker from the PVC, once the CNS task has ended and the bookkeeping
// that follows it is done. It does nothing when the receiver is nil, which is the case when protection is off.
//
// The patch names only the marker key and carries no resourceVersion, so it never conflicts with attach
// writers. It is idempotent: a marker that is already gone (the attach controller may have removed it as
// stale) or a PVC that is gone counts as success. Any other failure returns codes.Unavailable, so the retry
// finds the snapshot by its operation record and removes the marker then.
func (a *snapshotAdmission) removeMarker(ctx context.Context, k8sClient clientset.Interface) error {
	if a == nil {
		return nil
	}
	// The marker must come off even when the CreateSnapshot call has already hit its deadline or was
	// cancelled; with an expired context the patch fails at once and the marker stays on the PVC.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markerRemoveTimeout)
	defer cancel()
	log := logger.GetLogger(ctx)
	err := k8s.PatchPVCAnnotations(ctx, k8sClient, a.pvc.Namespace, a.pvc.Name,
		k8s.PVCAnnotationPatch{Remove: []string{a.markerKey}})
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("PVC %s/%s of volume %q is gone, so is the snapshot marker %q",
				a.pvc.Namespace, a.pvc.Name, a.volumeID, a.markerKey)
			return nil
		}
		return logger.LogNewErrorCodef(log, codes.Unavailable,
			"failed to remove the snapshot marker %q from PVC %s/%s, retry later: %v",
			a.markerKey, a.pvc.Namespace, a.pvc.Name, err)
	}
	log.Infof("Removed the snapshot marker %q from PVC %s/%s of volume %q",
		a.markerKey, a.pvc.Namespace, a.pvc.Name, a.volumeID)
	return nil
}

// cnsSnapshotFailure returns the error for a failed CNS CreateSnapshot call. It is createSnapshotCallError, except
// that a final code is returned only after the marker is removed: the CNS task is known to have ended, so the
// marker has no reason to stay. If the removal fails, the error is codes.Unavailable and the retry removes it.
func (c *controller) cnsSnapshotFailure(ctx context.Context, protectionOn bool, admission *snapshotAdmission,
	cause error, format string, args ...interface{}) error {
	code := createSnapshotFailureCode(ctx, protectionOn, cause)
	if code == codes.Internal && admission != nil {
		if err := admission.removeMarker(ctx, c.k8sClient); err != nil {
			return err
		}
	}
	return logger.LogNewErrorCodef(logger.GetLogger(ctx), code, format, args...)
}
