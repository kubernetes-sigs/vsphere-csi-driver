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

package cnsvolumepolicysync

import (
	"context"
	"fmt"
	"sort"
	"strings"

	cnstypes "github.com/vmware/govmomi/cns/types"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	policysyncv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	querySelectionNameTypeComplianceStatus = cnstypes.QuerySelectionNameType("COMPLIANCE_STATUS")
	itemCreateQPS                          = 50
	itemCreateBurst                        = 100
	maxUnmatchedEventIDs                   = 5
)

var scanQuerySelection = cnstypes.CnsQuerySelection{
	Names: []string{
		string(cnstypes.QuerySelectionNameTypePolicyId),
		string(querySelectionNameTypeComplianceStatus),
		string(cnstypes.QuerySelectionNameTypeVolumeType),
		string(cnstypes.QuerySelectionNameTypeBackingObjectDetails),
	},
}

type scanCandidate struct {
	pvc      *corev1.PersistentVolumeClaim
	pv       *corev1.PersistentVolume
	volumeID string // canonical lowercase FCD ID
}

// normalizeVolumeIDs trims, canonicalizes (lowercases), and de-duplicates requested volume IDs
// while preserving first-seen order.
func normalizeVolumeIDs(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		id := common.CanonicalVolumeID(strings.TrimSpace(raw))
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// Recovered items bypass candidate selection. Apply the same normalized
// volume filter to them and to items used for tracking and scheduling.
func volumeFilter(syncCR *policysyncv1alpha1.CnsVolumePolicySync) func(string) bool {
	if syncCR.Spec.AllVolumes {
		return func(string) bool { return true }
	}
	requested := sets.New(normalizeVolumeIDs(syncCR.Spec.VolumeIDs)...)
	return func(id string) bool { return requested.Has(common.CanonicalVolumeID(id)) }
}

// collectScanCandidates selects the bound vSphere CSI PVCs in scope for sync and, when scoped to
// spec.volumeIDs, returns any requested IDs that matched no bound PVC in this Supervisor.
func collectScanCandidates(
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	pvLister corelisters.PersistentVolumeLister,
	pvcLister corelisters.PersistentVolumeClaimLister,
) (candidates []scanCandidate, unmatched []string, err error) {
	if pvLister == nil || pvcLister == nil {
		return nil, nil, fmt.Errorf("PV or PVC lister is not initialized")
	}

	pvs, err := pvLister.List(labels.Everything())
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list PVs from cache: %w", err)
	}

	if !syncCR.Spec.AllVolumes {
		// Index bound vSphere CSI PVs by canonical volumeHandle so volumeIDs are resolved inside
		// this Supervisor before querying CNS.
		pvByVolID := make(map[string]*corev1.PersistentVolume, len(pvs))
		for _, pv := range pvs {
			if !isEligibleBoundVSpherePV(pv) {
				continue
			}
			volID := common.CanonicalVolumeID(pv.Spec.CSI.VolumeHandle)
			pvByVolID[volID] = pv
		}

		requestedIDs := normalizeVolumeIDs(syncCR.Spec.VolumeIDs)
		for _, id := range requestedIDs {
			pv, ok := pvByVolID[id]
			if !ok {
				unmatched = append(unmatched, id)
				continue
			}
			pvc, getErr := pvcLister.PersistentVolumeClaims(pv.Spec.ClaimRef.Namespace).Get(pv.Spec.ClaimRef.Name)
			if getErr != nil || !isBoundToPV(pvc, pv) {
				unmatched = append(unmatched, id)
				continue
			}
			candidates = append(candidates, scanCandidate{
				pvc:      pvc,
				pv:       pv,
				volumeID: id,
			})
		}
		return candidates, unmatched, nil
	}

	// AllVolumes: sweep every eligible bound vSphere CSI PVC in the Supervisor.
	pvByName := make(map[string]*corev1.PersistentVolume, len(pvs))
	for _, pv := range pvs {
		if isEligibleBoundVSpherePV(pv) {
			pvByName[pv.Name] = pv
		}
	}

	pvcs, err := pvcLister.List(labels.Everything())
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list PVCs from cache: %w", err)
	}
	for _, pvc := range pvcs {
		if pvc.Status.Phase != corev1.ClaimBound || pvc.DeletionTimestamp != nil || pvc.Spec.VolumeName == "" {
			continue
		}
		pv, ok := pvByName[pvc.Spec.VolumeName]
		if !ok {
			continue
		}
		if !isBoundToPV(pvc, pv) {
			continue
		}
		candidates = append(candidates, scanCandidate{
			pvc:      pvc,
			pv:       pv,
			volumeID: common.CanonicalVolumeID(pv.Spec.CSI.VolumeHandle),
		})
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].pvc.Namespace != candidates[j].pvc.Namespace {
			return candidates[i].pvc.Namespace < candidates[j].pvc.Namespace
		}
		return candidates[i].pvc.Name < candidates[j].pvc.Name
	})
	return candidates, nil, nil
}

func isEligibleBoundVSpherePV(pv *corev1.PersistentVolume) bool {
	if pv == nil || pv.DeletionTimestamp != nil {
		return false
	}
	if pv.Status.Phase != corev1.VolumeBound || pv.Spec.ClaimRef == nil {
		return false
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != common.VSphereCSIDriverName || pv.Spec.CSI.VolumeHandle == "" {
		return false
	}
	return pv.Spec.ClaimRef.Namespace != "" && pv.Spec.ClaimRef.Name != ""
}

// isBoundToPV checks both ends of a binding. Names can be reused while the two caches catch up.
// Callers check that the PV is an eligible vSphere PV first.
func isBoundToPV(pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume) bool {
	if pvc == nil || pvc.DeletionTimestamp != nil {
		return false
	}
	ref := pv.Spec.ClaimRef
	return pvc.Status.Phase == corev1.ClaimBound && pvc.Spec.VolumeName == pv.Name &&
		ref.Namespace == pvc.Namespace && ref.Name == pvc.Name && ref.UID == pvc.UID
}

// queryCNSVolumes fetches the CNS truth for the scan: cluster-wide when allVolumes is true, or
// strictly for the matched volumeIDs when scoped.
func queryCNSVolumes(
	ctx context.Context,
	volMgr volumes.Manager,
	supervisorID string,
	allVolumes bool,
	candidates []scanCandidate,
) (map[string]*cnsVolumeTruth, error) {
	if volMgr == nil {
		return nil, fmt.Errorf("volume manager is not initialized")
	}
	result := make(map[string]*cnsVolumeTruth)
	var (
		qr  *cnstypes.CnsQueryResult
		err error
	)
	if allVolumes {
		if len(candidates) == 0 {
			return result, nil
		}
		qr, err = utils.QueryAllVolumesForCluster(ctx, volMgr, supervisorID, scanQuerySelection)
		if err != nil {
			return nil, fmt.Errorf("failed to query CNS volumes for cluster %q: %w", supervisorID, err)
		}
	} else {
		if len(candidates) == 0 {
			return result, nil
		}
		cnsVols := make([]cnstypes.CnsVolume, 0, len(candidates))
		seen := make(map[string]struct{}, len(candidates))
		for _, c := range candidates {
			if _, dup := seen[c.volumeID]; dup {
				continue
			}
			seen[c.volumeID] = struct{}{}
			cnsVols = append(cnsVols, cnstypes.CnsVolume{
				VolumeId: cnstypes.CnsVolumeId{Id: c.pv.Spec.CSI.VolumeHandle},
			})
		}
		qr, err = utils.QueryVolumeDetailsBatched(ctx, volMgr, cnsVols, scanQuerySelection)
		if err != nil {
			return nil, fmt.Errorf("failed to query CNS volume details for %d volumes: %w", len(cnsVols), err)
		}
	}
	if qr == nil {
		return result, nil
	}
	for i := range qr.Volumes {
		vol := &qr.Volumes[i]
		id := common.CanonicalVolumeID(vol.VolumeId.Id)
		if id == "" {
			continue
		}
		result[id] = &cnsVolumeTruth{
			volumeID:         id,
			policyID:         vol.StoragePolicyId,
			complianceStatus: vol.ComplianceStatus,
			volumeType:       vol.VolumeType,
		}
	}
	return result, nil
}

// runScan executes the Scanning phase for syncCR: collects candidates, queries CNS, classifies
// each PVC, creates CnsVolumePolicySyncItems idempotently, and marks ScanComplete=True.
func (r *Reconciler) runScan(ctx context.Context, syncCR *policysyncv1alpha1.CnsVolumePolicySync, resumed bool) error {
	log := logger.GetLogger(ctx).With("sync", syncCR.Name, "syncUID", string(syncCR.UID))

	candidates, unmatched, err := collectScanCandidates(syncCR, r.pvLister, r.pvcLister)
	if err != nil {
		return err
	}
	if len(unmatched) > 0 && r.recorder != nil {
		sample := unmatched
		if len(sample) > maxUnmatchedEventIDs {
			sample = sample[:maxUnmatchedEventIDs]
		}
		r.recorder.Eventf(syncCR, corev1.EventTypeWarning, eventReasonUnmatchedVolumeIDs,
			"%d volumeID(s) matched no bound PVC in this Supervisor (e.g. %s)",
			len(unmatched), strings.Join(sample, ", "))
	}

	supervisorID := ""
	if r.configInfo != nil && r.configInfo.GetCfg() != nil {
		supervisorID = r.configInfo.GetCfg().Global.SupervisorID
	}
	cnsTruth, err := queryCNSVolumes(ctx, r.volumeManager, supervisorID, syncCR.Spec.AllVolumes, candidates)
	if err != nil {
		return err
	}

	// List any items already created by an earlier interrupted scan pass of this same sweep so we
	// neither recreate them nor count a PVC that already has an item as inSync.
	existingItems, err := r.listItemsBySyncUID(ctx, syncCR)
	if err != nil {
		return fmt.Errorf("failed to list existing items for sweep %q: %w", syncCR.Name, err)
	}
	// Retain the identities already accounted for even if the corresponding
	// PVC or item disappears before the end of this pass.
	inScope := volumeFilter(syncCR)
	existingByPVCUID := sets.New[string]()
	inSync := sets.New[string]()
	mergeScanItems := func(items []policysyncv1alpha1.CnsVolumePolicySyncItem) {
		for i := range items {
			item := &items[i]
			uid := item.Spec.PVCUID
			if uid == "" || !itemBelongsToSweep(item, syncCR) || !inScope(item.Spec.VolumeID) ||
				item.Name != policysyncv1alpha1.ItemName(string(syncCR.UID), uid) ||
				(item.Status.State != policysyncv1alpha1.VolumeSyncStatePlanned &&
					item.Status.State != policysyncv1alpha1.VolumeSyncStateSkipped) {
				continue
			}
			existingByPVCUID.Insert(uid)
			inSync.Delete(uid)
		}
	}
	mergeScanItems(existingItems)

	namespaces := make([]string, 0, len(candidates))
	for _, c := range candidates {
		namespaces = append(namespaces, c.pvc.Namespace)
	}

	policies, err := loadPolicySnapshot(ctx, r.client, r.csiNamespace, namespaces)
	if err != nil {
		return err
	}
	attachments, err := loadAttachmentSnapshot(ctx, namespaces, r.k8sClient, r.vaLister, r.client, r.vmOperatorClient)
	if err != nil {
		return err
	}

	limiter := r.itemCreateLimiter
	if limiter == nil {
		limiter = flowcontrol.NewTokenBucketRateLimiter(itemCreateQPS, itemCreateBurst)
	}

	guestVolumesByNamespace := make(map[string]map[string]struct{})
	for _, c := range candidates {
		if existingByPVCUID.Has(string(c.pvc.UID)) {
			continue
		}

		spcName, hasMigrationPair, spcErr := r.spcTracker.lookupSPC(ctx, c.pvc)
		if spcErr != nil {
			return fmt.Errorf("failed to check StoragePolicyChange for PVC %s/%s: %w",
				c.pvc.Namespace, c.pvc.Name, spcErr)
		}

		guestVolumes, loaded := guestVolumesByNamespace[c.pvc.Namespace]
		if !loaded {
			guestVolumes, err = listGuestVolumeNames(ctx, r.apiReader, c.pvc.Namespace)
			if err != nil {
				return err
			}
			guestVolumesByNamespace[c.pvc.Namespace] = guestVolumes
		}
		_, hasGuestMetadata := guestVolumes[c.pvc.Name]
		res := classifyPVC(classifyInput{
			pvc:              c.pvc,
			hasGuestMetadata: hasGuestMetadata,
			volumeID:         c.volumeID,
			cnsVol:           cnsTruth[c.volumeID],
			attached:         attachments.isAttached(c.pvc),
			coveringSPC:      spcName,
			hasMigrationPair: hasMigrationPair,
			policies:         policies,
			allowVKSPath:     r.allowVKSPath,
		})
		if res.inSync {
			inSync.Insert(string(c.pvc.UID))
			continue
		}

		if err := limiter.Wait(ctx); err != nil {
			return err
		}

		item, buildErr := r.buildSyncItem(syncCR, c, res)
		if buildErr != nil {
			return buildErr
		}
		if createErr := r.client.Create(ctx, item); createErr != nil {
			if !apierrors.IsAlreadyExists(createErr) {
				return fmt.Errorf("failed to create CnsVolumePolicySyncItem %s/%s: %w",
					item.Namespace, item.Name, createErr)
			}
			// A previous pass may also have created items for other PVCs.
			resumed = true
		}
		existingByPVCUID.Insert(string(c.pvc.UID))
	}

	// A create from an interrupted pass may commit after the first list.
	// Merge only scan-created plans and skips. Never shrink the expected
	// set to hide a lost item, or count an in-sync PVC a second time.
	if resumed {
		current, err := r.listItemsBySyncUID(ctx, syncCR)
		if err != nil {
			return fmt.Errorf("failed to verify resumed scan %q: %w", syncCR.Name, err)
		}
		mergeScanItems(current)
	}

	// Update parent status with scan totals and ScanComplete=True.
	updated := syncCR.DeepCopy()
	updated.Status.Summary.Scanned = int32(len(existingByPVCUID) + len(inSync))
	updated.Status.Summary.InSync = int32(len(inSync))
	updated.Status.Summary.Unmatched = int32(len(unmatched))
	updated.Status.UnmatchedVolumeIDs = unmatched

	now := metav1.NewTime(r.now())
	meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
		Type:               policysyncv1alpha1.ConditionScanComplete,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: updated.Generation,
		LastTransitionTime: now,
		Reason:             policysyncv1alpha1.ReasonScanned,
		Message:            fmt.Sprintf("scanned %d PVCs (%d in sync)", updated.Status.Summary.Scanned, len(inSync)),
	})

	if !updated.Spec.DryRun {
		updated.Status.Phase = policysyncv1alpha1.SyncPhaseModifying
		meta.SetStatusCondition(&updated.Status.Conditions, metav1.Condition{
			Type:               policysyncv1alpha1.ConditionReady,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: updated.Generation,
			LastTransitionTime: now,
			Reason:             policysyncv1alpha1.ReasonModifying,
			Message:            "applying planned storage policy updates",
		})
	}

	if err := r.client.Status().Update(ctx, updated); err != nil {
		return fmt.Errorf("failed to update scan completion status on %q: %w", syncCR.Name, err)
	}
	*syncCR = *updated
	log.Infof("Scan completed: scanned=%d inSync=%d unmatched=%d",
		updated.Status.Summary.Scanned, len(inSync), len(unmatched))
	return nil
}

func (r *Reconciler) buildSyncItem(
	syncCR *policysyncv1alpha1.CnsVolumePolicySync,
	c scanCandidate,
	res classifyResult,
) (*policysyncv1alpha1.CnsVolumePolicySyncItem, error) {
	now := metav1.NewTime(r.now())
	itemLabels := map[string]string{
		policysyncv1alpha1.LabelSync:    syncCR.Name,
		policysyncv1alpha1.LabelSyncUID: string(syncCR.UID),
		policysyncv1alpha1.LabelState:   string(res.state),
	}
	if res.guestCluster != "" && len(content.IsLabelValue(res.guestCluster)) == 0 {
		itemLabels[policysyncv1alpha1.LabelGuestCluster] = res.guestCluster
	}

	item := &policysyncv1alpha1.CnsVolumePolicySyncItem{
		ObjectMeta: metav1.ObjectMeta{
			Name:      policysyncv1alpha1.ItemName(string(syncCR.UID), string(c.pvc.UID)),
			Namespace: c.pvc.Namespace,
			Labels:    itemLabels,
		},
		Spec: policysyncv1alpha1.CnsVolumePolicySyncItemSpec{
			SyncName:            syncCR.Name,
			SyncUID:             string(syncCR.UID),
			PVCName:             c.pvc.Name,
			PVCUID:              string(c.pvc.UID),
			VolumeID:            c.volumeID,
			FromStoragePolicyID: res.fromPolicyID,
			ToStoragePolicyID:   res.toPolicyID,
			PreviousVAC:         res.previousVAC,
			TargetVAC:           res.targetVAC,
			ComplianceStatus:    res.complianceStatus,
			GuestCluster:        res.guestCluster,
			GuestClusterID:      res.guestClusterID,
		},
		Status: policysyncv1alpha1.CnsVolumePolicySyncItemStatus{
			State:              res.state,
			Reason:             res.reason,
			Message:            policysyncv1alpha1.TruncateMessage(res.message),
			LastTransitionTime: now,
			GuestPVCNamespace:  res.guestPVCNamespace,
			GuestPVCName:       res.guestPVCName,
		},
	}

	if err := controllerutil.SetControllerReference(syncCR, item, r.scheme); err != nil {
		return nil, fmt.Errorf("failed to set ownerReference on item %s/%s: %w", item.Namespace, item.Name, err)
	}
	return item, nil
}
