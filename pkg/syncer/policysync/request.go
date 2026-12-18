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

// Package policysync verifies the Supervisor request shared by admission and pvCSI.
package policysync

import (
	"context"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cnsoperator "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
)

// ErrUnconfirmed indicates that the Supervisor has not confirmed publication yet.
var ErrUnconfirmed = errors.New("policy sync hint publication has not been confirmed")

// ActiveItem checks the backing PVC identity, item ownership and sweep state.
// A malformed hint with a readable sweep UID can still receive a failure result.
func ActiveItem(ctx context.Context, reader client.Reader, pvc *corev1.PersistentVolumeClaim,
	hint *policysync.PolicySyncHint) (*policysync.CnsVolumePolicySyncItem, error) {
	item := &policysync.CnsVolumePolicySyncItem{}
	itemKey := client.ObjectKey{Namespace: pvc.Namespace, Name: policysync.ItemName(hint.SweepUID, string(pvc.UID))}
	if err := reader.Get(ctx, itemKey, item); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read Supervisor policy sync item: %w", err)
	}
	spec := &item.Spec
	owner := metav1.GetControllerOf(item)
	if item.DeletionTimestamp != nil || spec.SyncName == "" || spec.SyncUID != hint.SweepUID ||
		spec.PVCName != pvc.Name || spec.PVCUID != string(pvc.UID) ||
		spec.GuestCluster == "" || spec.GuestClusterID == "" || item.UID == "" ||
		owner == nil || owner.UID != k8stypes.UID(spec.SyncUID) ||
		owner.Kind != "CnsVolumePolicySync" || owner.Name != spec.SyncName ||
		owner.APIVersion != cnsoperator.SchemeGroupVersion.String() ||
		(item.Status.State != policysync.VolumeSyncStateAwaitingGuest &&
			item.Status.State != policysync.VolumeSyncStateInProgress) {
		return nil, nil
	}

	sweep := &policysync.CnsVolumePolicySync{}
	if err := reader.Get(ctx, client.ObjectKey{Name: spec.SyncName}, sweep); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read Supervisor policy sync sweep: %w", err)
	}
	if string(sweep.UID) != spec.SyncUID || sweep.DeletionTimestamp != nil || sweep.Spec.DryRun ||
		sweep.Status.Phase != policysync.SyncPhaseModifying ||
		!meta.IsStatusConditionTrue(sweep.Status.Conditions, policysync.ConditionScanComplete) {
		return nil, nil
	}
	if item.Status.HintWrittenTime == nil || item.Status.HintWrittenTime.IsZero() {
		return nil, ErrUnconfirmed
	}
	return item, nil
}

// MatchesHint verifies the fields that authorize a guest change.
func MatchesHint(hint *policysync.PolicySyncHint, spec *policysync.CnsVolumePolicySyncItemSpec) bool {
	policyID := strings.TrimSpace(spec.ToStoragePolicyID)
	return hint.Sweep == spec.SyncName && hint.TargetVAC == spec.TargetVAC && hint.PreviousVAC == spec.PreviousVAC &&
		policyID != "" && (hint.StoragePolicyID == "" || strings.EqualFold(strings.TrimSpace(hint.StoragePolicyID), policyID))
}
