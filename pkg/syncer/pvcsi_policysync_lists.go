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

package syncer

import (
	"context"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"

	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

const guestPolicySyncListBatchDelay = 10 * time.Millisecond

type guestPolicySyncListBatch[T any] struct {
	keys           sets.Set[string]
	done           chan struct{}
	results        map[string]T
	err            error
	leaderCanceled bool
}

type guestPolicySyncLists[T any] struct {
	mu      sync.Mutex
	pending *guestPolicySyncListBatch[T]
}

// read shares a live list among workers already waiting at the same preflight step.
// The batch closes before the first API call. A later caller always gets a fresh
// snapshot, even if a previous list is still running.
func (l *guestPolicySyncLists[T]) read(ctx context.Context, key string,
	list func(context.Context, sets.Set[string]) (map[string]T, error)) (T, error) {
	result, err, retry := l.readBatch(ctx, key, list)
	if retry && ctx.Err() == nil {
		// A leader can be near its own deadline when a healthy worker joins.
		// Join one fresh batch before falling back to ordinary queue backoff.
		result, err, _ = l.readBatch(ctx, key, list)
	}
	return result, err
}

func (l *guestPolicySyncLists[T]) readBatch(ctx context.Context, key string,
	list func(context.Context, sets.Set[string]) (map[string]T, error)) (T, error, bool) {
	l.mu.Lock()
	batch := l.pending
	leader := batch == nil
	if leader {
		batch = &guestPolicySyncListBatch[T]{keys: sets.New[string](), done: make(chan struct{})}
		l.pending = batch
	}
	batch.keys.Insert(key)
	l.mu.Unlock()

	if leader {
		timer := time.NewTimer(guestPolicySyncListBatchDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
		l.mu.Lock()
		l.pending = nil
		l.mu.Unlock()

		// Close the batch even when the leader timed out before the first page.
		if batch.err = ctx.Err(); batch.err == nil {
			batch.results, batch.err = list(ctx, batch.keys)
		}
		batch.leaderCanceled = batch.err != nil && ctx.Err() != nil
		close(batch.done)
	}
	select {
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err(), false
	case <-batch.done:
		return batch.results[key], batch.err, !leader && batch.leaderCanceled
	}
}

type guestPolicySyncPVMatch struct {
	pv        *corev1.PersistentVolume
	duplicate bool
}

func (w *guestPolicySyncWatcher) listGuestPVs(ctx context.Context,
	handles sets.Set[string]) (map[string]guestPolicySyncPVMatch, error) {
	matches := make(map[string]guestPolicySyncPVMatch, handles.Len())
	opts := metav1.ListOptions{Limit: 500}
	for {
		page, err := w.guest.CoreV1().PersistentVolumes().List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for i := range page.Items {
			pv := &page.Items[i]
			if !isGuestPolicySyncPV(pv) || !handles.Has(pv.Spec.CSI.VolumeHandle) {
				continue
			}
			handle := pv.Spec.CSI.VolumeHandle
			if match := matches[handle]; match.pv != nil {
				match.duplicate = true
				matches[handle] = match
			} else {
				matches[handle] = guestPolicySyncPVMatch{pv: pv.DeepCopy()}
			}
		}
		if page.Continue == "" {
			return matches, nil
		}
		opts.Continue = page.Continue
	}
}

func (w *guestPolicySyncWatcher) listGuestAttachments(ctx context.Context,
	pvNames sets.Set[string]) (map[string]bool, error) {
	attached := make(map[string]bool, pvNames.Len())
	opts := metav1.ListOptions{Limit: 500}
	for {
		page, err := w.guest.StorageV1().VolumeAttachments().List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for i := range page.Items {
			name := ptr.Deref(page.Items[i].Spec.Source.PersistentVolumeName, "")
			if pvNames.Has(name) {
				// Pending and deleting attachments still count as in use.
				attached[name] = true
			}
		}
		if page.Continue == "" || len(attached) == pvNames.Len() {
			return attached, nil
		}
		opts.Continue = page.Continue
	}
}

type guestPolicySyncVACSelection struct {
	vac    *storagev1.VolumeAttributesClass
	reason string
}

func (w *guestPolicySyncWatcher) listGuestVACs(ctx context.Context,
	targets sets.Set[string]) (map[string]guestPolicySyncVACSelection, error) {
	matches := make(map[string]guestPolicySyncVACSelection, targets.Len())
	for target := range targets {
		matches[target] = guestPolicySyncVACSelection{reason: policy.ReasonNoVACInGuest}
	}
	opts := metav1.ListOptions{Limit: 500}
	for {
		page, err := w.guest.StorageV1().VolumeAttributesClasses().List(ctx, opts)
		if err != nil {
			return nil, err
		}
		for i := range page.Items {
			vac := &page.Items[i]
			target := guestTargetMapping(vac)
			match, ok := matches[target]
			if !ok {
				continue
			}
			if match.reason != policy.ReasonNoVACInGuest {
				matches[target] = guestPolicySyncVACSelection{reason: policy.ReasonAmbiguousVACInGuest}
			} else {
				matches[target] = guestPolicySyncVACSelection{vac: vac.DeepCopy()}
			}
		}
		if page.Continue == "" {
			return matches, nil
		}
		opts.Continue = page.Continue
	}
}

func guestTargetMapping(vac *storagev1.VolumeAttributesClass) string {
	if vac.DeletionTimestamp != nil {
		return ""
	}
	return guestSupervisorVAC(vac)
}

// VAC protection can keep a source class terminating until its PVCs move off it.
// Its mapping still identifies the previous policy.
func guestSupervisorVAC(vac *storagev1.VolumeAttributesClass) string {
	if vac.UID == "" || vac.DriverName != common.VSphereCSIDriverName {
		return ""
	}
	var target string
	for key, value := range vac.Parameters {
		if strings.EqualFold(key, common.AttributeSupervisorVolumeAttributesClass) {
			if value == "" || (target != "" && value != target) {
				return ""
			}
			target = value
		}
	}
	return target
}

func indexGuestPolicySyncPV(obj any) ([]string, error) {
	pv := obj.(*corev1.PersistentVolume)
	if isGuestPolicySyncPV(pv) {
		return []string{pv.Spec.CSI.VolumeHandle}, nil
	}
	return nil, nil
}

func isGuestPolicySyncPV(pv *corev1.PersistentVolume) bool {
	return pv.Spec.CSI != nil && pv.Spec.CSI.Driver == common.VSphereCSIDriverName && pv.Spec.CSI.VolumeHandle != ""
}

// Only use the shared index as a lookup hint for observation. A cached
// singleton cannot establish uniqueness before a guest modification.
func (w *guestPolicySyncWatcher) readGuestBinding(ctx context.Context, item *policy.CnsVolumePolicySyncItem) (
	*corev1.PersistentVolume, *corev1.PersistentVolumeClaim, error) {
	handle, g := item.Spec.PVCName, item.Status.Guest
	var pv *corev1.PersistentVolume
	if g != nil && g.Phase == policy.GuestSyncPhaseApplied {
		candidates, err := w.pvIndexer.ByIndex(guestPolicySyncPVIndex, handle)
		if err != nil {
			return nil, nil, err
		}
		if len(candidates) == 1 {
			pv, err = w.guest.CoreV1().PersistentVolumes().Get(ctx,
				candidates[0].(*corev1.PersistentVolume).Name, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				return nil, nil, err
			}
		}
	}
	if pv == nil || !isGuestPolicySyncPV(pv) || pv.Spec.CSI.VolumeHandle != handle {
		match, err := w.pvLists.read(ctx, handle, w.listGuestPVs)
		if err != nil {
			return nil, nil, err
		}
		if match.pv == nil || match.duplicate {
			return nil, nil, &guestRejection{policy.ReasonStaleRequest, "expected one guest PV referencing the Supervisor PVC"}
		}
		pv = match.pv
	}
	ref := pv.Spec.ClaimRef
	if pv.UID == "" || pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound ||
		(g != nil && string(pv.UID) != g.PVUID) || ref == nil || ref.Namespace == "" || ref.Name == "" ||
		string(ref.UID) != item.Spec.GuestPVCUID ||
		(item.Status.GuestPVCName != "" && ref.Name != item.Status.GuestPVCName) ||
		(item.Status.GuestPVCNamespace != "" && ref.Namespace != item.Status.GuestPVCNamespace) ||
		common.IsGuestNFSPersistentVolume(pv) || common.IsFVSStorageClassName(pv.Spec.StorageClassName) ||
		IsFileVolume(pv) || pv.Spec.CSI.VolumeAttributes[common.AttributeDiskType] == common.DiskTypeFileVolume ||
		strings.EqualFold(pv.Spec.CSI.FSType, common.NfsFsType) || strings.EqualFold(pv.Spec.CSI.FSType, common.NfsV4FsType) {
		return nil, nil, &guestRejection{policy.ReasonStaleRequest, "expected a bound block PV for the scanned guest claim"}
	}
	pvc, err := w.guest.CoreV1().PersistentVolumeClaims(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, nil, err
	}
	if apierrors.IsNotFound(err) || pvc.UID != ref.UID || pvc.ResourceVersion == "" || pvc.DeletionTimestamp != nil ||
		pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName != pv.Name || common.IsFVSPersistentVolumeClaim(pvc) {
		return nil, nil, &guestRejection{policy.ReasonStaleRequest, "guest claim no longer matches its PV"}
	}
	return pv, pvc, nil
}
