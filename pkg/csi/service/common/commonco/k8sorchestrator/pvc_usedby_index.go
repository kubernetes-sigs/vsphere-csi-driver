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

package k8sorchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"

	v1 "k8s.io/api/core/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// pvcUsedByVMIndex indexes PVCs by the VMs named in their used-by annotation keys, so that the PVCs
// a VM uses can be found without listing every PVC of a namespace.
const pvcUsedByVMIndex = "pvcUsedByVM"

// pvcUsedByVMIndexKey returns the index key for the PVCs in namespace used by the VM with
// vmInstanceUUID.
func pvcUsedByVMIndexKey(namespace, vmInstanceUUID string) string {
	return namespace + "/" + vmInstanceUUID
}

// pvcUsedByVMIndexFunc returns one index key for each used-by VM annotation key on the PVC.
func pvcUsedByVMIndexFunc(obj interface{}) ([]string, error) {
	pvc, ok := obj.(*v1.PersistentVolumeClaim)
	if !ok {
		return nil, errors.New("expected PersistentVolumeClaim")
	}
	var keys []string
	for key := range pvc.Annotations {
		if vmInstanceUUID, found := strings.CutPrefix(key, attachintent.UsedByVMPrefix); found {
			keys = append(keys, pvcUsedByVMIndexKey(pvc.Namespace, vmInstanceUUID))
		}
	}
	return keys, nil
}

// ListPVCsUsedByVM returns the PVCs in namespace that have the used-by annotation key of the VM with
// vmInstanceUUID, from the informer cache. It returns an error if the PVC informer or its index is
// not registered, or the cache has not synced.
func (c *K8sOrchestrator) ListPVCsUsedByVM(ctx context.Context, namespace,
	vmInstanceUUID string) ([]*v1.PersistentVolumeClaim, error) {
	log := logger.GetLogger(ctx)
	informer := c.informerManager.GetPVCInformer()
	if informer == nil {
		return nil, errors.New("PVC informer is not registered")
	}
	if !informer.HasSynced() {
		return nil, errors.New("PVC cache has not synced")
	}
	objs, err := informer.GetIndexer().ByIndex(pvcUsedByVMIndex, pvcUsedByVMIndexKey(namespace, vmInstanceUUID))
	if err != nil {
		return nil, fmt.Errorf("failed to look up the PVCs used by VM %s in namespace %s: %w",
			vmInstanceUUID, namespace, err)
	}
	pvcs := make([]*v1.PersistentVolumeClaim, 0, len(objs))
	for _, obj := range objs {
		if pvc, ok := obj.(*v1.PersistentVolumeClaim); ok {
			pvcs = append(pvcs, pvc)
		}
	}
	log.Infof("Found %d PVCs used by VM %s in namespace %s", len(pvcs), vmInstanceUUID, namespace)
	return pvcs, nil
}
