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
	"maps"
	"slices"
	"strconv"
	"strings"

	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/workqueue"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	// legacyFileExpansionConfigMapName is the parameter of the guest
	// vsphere-csi-legacy-file-volume-expansion ValidatingAdmissionPolicy.
	legacyFileExpansionConfigMapName = "vsphere-csi-legacy-file-expansion"
	legacyFileExpansionKeyAllowed    = "expansionAllowed"
	legacyFileExpansionKeyReason     = "reason"
	legacyFileExpansionKeyClasses    = "storageClasses"
)

// startLegacyFileExpansionGuard turns the legacy file expansion FSS off on the Supervisor
// when vCenter is older than 9.0. Guests then reject the expansion at their API server.
func startLegacyFileExpansionGuard(ctx context.Context, k8sClient clientset.Interface,
	about vimtypes.AboutInfo, fss cnsconfig.FeatureStatesConfigInfo) {
	disable := legacyFileExpansionGuard(ctx, about, fss.Name)
	if disable == nil {
		return
	}
	err := k8s.NewInformer(ctx, k8sClient).AddConfigMapListener(ctx, k8sClient, fss.Namespace, disable,
		func(_, newObj interface{}) { disable(newObj) }, nil)
	if err != nil {
		logger.GetLogger(ctx).Errorf("failed to watch %q. Err: %v", fss.Name, err)
	}
}

// legacyFileExpansionGuard returns a ConfigMap handler that turns the flag off,
// or nil when vCenter is 9.0 or later or its version can't be read.
func legacyFileExpansionGuard(ctx context.Context, about vimtypes.AboutInfo, fssName string) func(obj interface{}) {
	log := logger.GetLogger(ctx)
	supported, err := cnsvsphere.IsvSphereVersion90orAbove(ctx, about)
	if err != nil {
		log.Errorf("failed to check vCenter version %q for %q. Err: %v",
			about.Version, common.LegacyVsanFileShareExpansion, err)
		return nil
	}
	if supported {
		return nil
	}
	return func(obj interface{}) {
		cm, ok := obj.(*v1.ConfigMap)
		if !ok || cm.Name != fssName || !isLegacyFlagEnabled(cm.Data) {
			return
		}
		log.Warnf("%q requires vCenter 9.0 or later, found %q. Disabling it.",
			common.LegacyVsanFileShareExpansion, about.Version)
		if err := commonco.ContainerOrchestratorUtility.DisableFSS(ctx,
			common.LegacyVsanFileShareExpansion); err != nil {
			log.Errorf("failed to disable %q. Err: %v", common.LegacyVsanFileShareExpansion, err)
		}
	}
}

// isLegacyFlagEnabled reads the legacy file expansion flag the same way the driver reads FSS values.
func isLegacyFlagEnabled(data map[string]string) bool {
	enabled, _ := strconv.ParseBool(data[common.LegacyVsanFileShareExpansion])
	return enabled
}

// startLegacyFileExpansionParams keeps the guest ConfigMap that the legacy file
// expansion ValidatingAdmissionPolicy reads. Call it before the informers start.
func startLegacyFileExpansionParams(ctx context.Context, im *k8s.InformerManager,
	k8sClient clientset.Interface, internalFSS, supervisorFSS cnsconfig.FeatureStatesConfigInfo) error {
	log := logger.GetLogger(ctx)
	// Only guest manifests with this flag ship the policy and the RBAC for the ConfigMap.
	internal, err := k8sClient.CoreV1().ConfigMaps(internalFSS.Namespace).Get(ctx, internalFSS.Name,
		metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return logger.LogNewErrorf(log, "failed to get configmap %q. Err: %v", internalFSS.Name, err)
	}
	if _, ok := internal.Data[common.LegacyVsanFileShareExpansion]; !ok {
		return nil
	}

	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())
	go func() {
		<-ctx.Done()
		queue.ShutDown()
	}()
	enqueue := func(interface{}) { queue.Add(legacyFileExpansionConfigMapName) }
	update := func(_, _ interface{}) { queue.Add(legacyFileExpansionConfigMapName) }
	enqueueConfigMap := func(obj interface{}) {
		if cm, ok := obj.(*v1.ConfigMap); ok && cm.Name != internalFSS.Name &&
			cm.Name != supervisorFSS.Name && cm.Name != legacyFileExpansionConfigMapName {
			return
		}
		queue.Add(legacyFileExpansionConfigMapName)
	}
	if err := im.AddStorageClassListener(ctx, enqueue, update, enqueue); err != nil {
		return err
	}
	if err := im.AddConfigMapListener(ctx, k8sClient, internalFSS.Namespace, enqueueConfigMap,
		func(_, newObj interface{}) { enqueueConfigMap(newObj) }, enqueueConfigMap); err != nil {
		return err
	}
	go func() {
		for {
			key, quit := queue.Get()
			if quit {
				return
			}
			if err := syncLegacyFileExpansionParams(ctx, k8sClient, internalFSS, supervisorFSS); err != nil {
				log.Errorf("failed to update configmap %q. Err: %v", legacyFileExpansionConfigMapName, err)
				queue.AddRateLimited(key)
			} else {
				queue.Forget(key)
			}
			queue.Done(key)
		}
	}()
	return nil
}

// syncLegacyFileExpansionParams creates or updates the policy parameter ConfigMap.
func syncLegacyFileExpansionParams(ctx context.Context, k8sClient clientset.Interface,
	internalFSS, supervisorFSS cnsconfig.FeatureStatesConfigInfo) error {
	guestEnabled, err := isFlagSet(ctx, k8sClient, internalFSS)
	if err != nil {
		return err
	}
	supervisorEnabled, err := isFlagSet(ctx, k8sClient, supervisorFSS)
	if err != nil {
		return err
	}
	scs, err := k8sClient.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	data := legacyFileExpansionParams(guestEnabled, supervisorEnabled, scs.Items)

	configMaps := k8sClient.CoreV1().ConfigMaps(internalFSS.Namespace)
	cm, err := configMaps.Get(ctx, legacyFileExpansionConfigMapName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = configMaps.Create(ctx, &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: legacyFileExpansionConfigMapName, Namespace: internalFSS.Namespace},
			Data:       data,
		}, metav1.CreateOptions{})
		return err
	}
	if err != nil || maps.Equal(cm.Data, data) {
		return err
	}
	cm.Data = data
	_, err = configMaps.Update(ctx, cm, metav1.UpdateOptions{})
	return err
}

// isFlagSet reports whether the legacy file expansion flag is true in the given ConfigMap.
func isFlagSet(ctx context.Context, k8sClient clientset.Interface,
	fss cnsconfig.FeatureStatesConfigInfo) (bool, error) {
	cm, err := k8sClient.CoreV1().ConfigMaps(fss.Namespace).Get(ctx, fss.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return isLegacyFlagEnabled(cm.Data), nil
}

// legacyFileExpansionParams builds the policy parameters.
func legacyFileExpansionParams(guestEnabled, supervisorEnabled bool,
	scs []storagev1.StorageClass) map[string]string {
	reason := ""
	if !guestEnabled {
		reason = "the " + common.LegacyVsanFileShareExpansion + " feature is not enabled in this cluster"
	} else if !supervisorEnabled {
		reason = "the " + common.LegacyVsanFileShareExpansion +
			" feature is not enabled on the Supervisor (it requires vCenter 9.0 or later)"
	}
	var classes []string
	for i := range scs {
		if isLegacyFileStorageClass(&scs[i]) {
			classes = append(classes, scs[i].Name)
		}
	}
	slices.Sort(classes)
	return map[string]string{
		legacyFileExpansionKeyAllowed: strconv.FormatBool(guestEnabled && supervisorEnabled),
		legacyFileExpansionKeyReason:  reason,
		legacyFileExpansionKeyClasses: strings.Join(classes, ","),
	}
}

// isLegacyFileStorageClass reports whether a guest StorageClass can hold a legacy vSAN file share.
// Guest NFS classes (server parameter) and FVS classes are excluded.
func isLegacyFileStorageClass(sc *storagev1.StorageClass) bool {
	if sc.Provisioner != common.VSphereCSIDriverName {
		return false
	}
	svClass := sc.Name
	for k, v := range sc.Parameters {
		if strings.EqualFold(k, "server") && v != "" {
			return false
		}
		if strings.EqualFold(k, common.AttributeSupervisorStorageClass) && v != "" {
			svClass = v
		}
	}
	return !common.IsFVSStorageClassName(svClass)
}
