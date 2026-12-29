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

package cnsregistervolume

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apitypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientConfig "sigs.k8s.io/controller-runtime/pkg/client/config"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsregistervolumev1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsregistervolume/v1alpha1"
	storagepolicyusagev1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/conditions"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer"
)

// newCnsOperatorClientFn builds the client used to update StoragePolicyUsage.
// It is a variable so tests can supply a fake client.
var newCnsOperatorClientFn = func(ctx context.Context) (client.Client, error) {
	restConfig, err := clientConfig.GetConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to get Kubernetes config: %w", err)
	}
	return k8s.NewClientForGroup(ctx, restConfig, apis.GroupName)
}

// isStorageQuotaCharged reports whether this registration must not charge the
// StoragePolicyUsage again. The condition is durable, so this holds across
// retries and controller restarts.
func isStorageQuotaCharged(instance *cnsregistervolumev1alpha1.CnsRegisterVolume) bool {
	cond := conditions.Get(instance, cnsregistervolumev1alpha1.ConditionStorageQuotaCharged)
	return cond != nil && cond.Status == metav1.ConditionTrue
}

// chargeStorageQuota adds pvCapacity to Used on the StoragePolicyUsage of the
// volume's storage class, unless the full sync already counts the volume. It
// must be called before this registration creates the CnsVolumeInfo.
//
// The full sync creates the CnsVolumeInfo of any Bound PV that lacks one, and
// then sets Used to the total of the Bound PVs that have one. It can do both
// between the bind and this charge, so adding unconditionally counts the volume
// twice (UBMCNS-2973). Instead, an existing CnsVolumeInfo means the full sync
// owns the count and nothing is added.
//
// The order of the reads closes the race: the StoragePolicyUsage is read first,
// the CnsVolumeInfo second, and the update carries the resourceVersion of the
// first read. If the full sync counts the volume after the CnsVolumeInfo was
// found missing, either its write makes this update conflict, and the retry
// finds the CnsVolumeInfo, or this update makes the full sync's write conflict,
// and the full sync skips the StoragePolicyUsage for that cycle.
//
// Once this registration has created the CnsVolumeInfo, that alone stops a retry
// from charging again. The StorageQuotaCharged condition covers a failure
// between the charge and that create. It is published first and kept when the
// outcome of the charge is unknown, so any remaining error is an under-count,
// which the next full sync corrects.
func (r *ReconcileCnsRegisterVolume) chargeStorageQuota(ctx context.Context,
	instance *cnsregistervolumev1alpha1.CnsRegisterVolume, volumeID, storageClassName string,
	pvCapacity resource.Quantity, isRestore bool) error {
	log := logger.GetLogger(ctx)
	if isStorageQuotaCharged(instance) {
		log.Infof("Storage quota of CnsRegisterVolume %s/%s is already charged; skipping",
			instance.Namespace, instance.Name)
		return nil
	}
	if isRestore {
		// The handover cannot use a terminating CnsVolumeInfo and is retried until it is gone.
		// Wait for that here, so that it is not mistaken for one that the full sync counts.
		volumeInfo, err := r.volumeInfoService.GetLiveVolumeInfo(ctx, volumeID)
		if err != nil {
			return err
		}
		if volumeInfo != nil && volumeInfo.DeletionTimestamp != nil {
			return fmt.Errorf("CnsVolumeInfo %s of restored volume %q is terminating", volumeInfo.Name, volumeID)
		}
	}
	cnsOperatorClient, err := newCnsOperatorClientFn(ctx)
	if err != nil {
		return fmt.Errorf("failed to create cns operator client: %w", err)
	}
	spuName := storageClassName + "-" + storagepolicyusagev1alpha3.NameSuffixForPVC
	spu := &storagepolicyusagev1alpha3.StoragePolicyUsage{}
	if err = cnsOperatorClient.Get(ctx, apitypes.NamespacedName{
		Namespace: instance.Namespace, Name: spuName}, spu); err != nil {
		return fmt.Errorf("failed to fetch %s %q in namespace %q: %w",
			storagepolicyusagev1alpha3.CRDSingular, spuName, instance.Namespace, err)
	}
	if err = publishConditions(ctx, r, instance, trueCondition(
		cnsregistervolumev1alpha1.ConditionStorageQuotaCharged,
		cnsregistervolumev1alpha1.ReasonChargeAttempted,
		"The volume is charged at most once by this registration")); err != nil {
		return fmt.Errorf("failed to record the storage quota charge: %w", err)
	}

	// The volume already exists, so there is no in-flight operation to reserve for: Used is charged in
	// a single update and Reserved, which may hold reservations of other operations, is left untouched.
	var countedByFullSync bool
	var lookupErr error
	err = syncer.UpdateStoragePolicyUsage(ctx, cnsOperatorClient, spu,
		func(patched *storagepolicyusagev1alpha3.StoragePolicyUsage) bool {
			// Runs again after every conflict, against the re-read StoragePolicyUsage. A terminating
			// CnsVolumeInfo also counts as existing, because the full sync includes it in its total.
			volumeInfo, getErr := r.volumeInfoService.GetLiveVolumeInfo(ctx, volumeID)
			lookupErr, countedByFullSync = getErr, volumeInfo != nil
			if lookupErr != nil || countedByFullSync {
				return false
			}
			quotaUsage := patched.Status.ResourceTypeLevelQuotaUsage
			if quotaUsage == nil {
				quotaUsage = &storagepolicyusagev1alpha3.QuotaUsageDetails{}
				patched.Status.ResourceTypeLevelQuotaUsage = quotaUsage
			}
			if quotaUsage.Used != nil {
				quotaUsage.Used.Add(pvCapacity)
			} else {
				usedQty := *resource.NewQuantity(pvCapacity.Value(), pvCapacity.Format)
				quotaUsage.Used = &usedQty
			}
			return true
		})
	if lookupErr != nil || apierrors.IsConflict(err) {
		// Nothing was written, so let the retry charge.
		if revertErr := publishConditions(ctx, r, instance, falseCondition(
			cnsregistervolumev1alpha1.ConditionStorageQuotaCharged,
			cnsregistervolumev1alpha1.ReasonChargeNotApplied,
			"The volume could not be charged and will be retried")); revertErr != nil {
			log.Errorf("CnsRegisterVolume %s/%s will not retry its storage quota charge; the next full sync "+
				"counts the volume: %v", instance.Namespace, instance.Name, revertErr)
		}
	}
	if lookupErr != nil {
		return lookupErr
	}
	if err != nil {
		return fmt.Errorf("failed to update %s %q in namespace %q: %w",
			storagepolicyusagev1alpha3.CRDSingular, spu.Name, spu.Namespace, err)
	}
	if countedByFullSync {
		log.Infof("CnsVolumeInfo of volume %q already exists, so the full sync counts it; not increasing the "+
			"used field of storagepolicyusage CR: %q in namespace: %q", volumeID, spu.Name, spu.Namespace)
		return nil
	}
	log.Infof("Successfully increased the used field by %s for storagepolicyusage CR: %q in namespace: %q",
		pvCapacity.String(), spu.Name, spu.Namespace)
	return nil
}
