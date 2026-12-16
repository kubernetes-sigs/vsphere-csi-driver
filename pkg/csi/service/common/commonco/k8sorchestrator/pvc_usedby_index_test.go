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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

func usedByTestPVC(namespace, name string, annotations map[string]string) *v1.PersistentVolumeClaim {
	return &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name,
		Annotations: annotations}}
}

func TestPVCUsedByVMIndexFunc(t *testing.T) {
	keys, err := pvcUsedByVMIndexFunc(usedByTestPVC("ns1", "pvc-1", map[string]string{
		attachintent.UsedByVMPrefix + "vm-a":       "",
		attachintent.UsedByVMPrefix + "vm-b":       "dependent_persistent",
		attachintent.UsedByLegacyPrefix + "bios-c": "dependent_persistent",
		"other": "x",
	}))
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"ns1/vm-a", "ns1/vm-b"}, keys)

	keys, err = pvcUsedByVMIndexFunc(usedByTestPVC("ns1", "pvc-1", nil))
	require.NoError(t, err)
	assert.Empty(t, keys)

	_, err = pvcUsedByVMIndexFunc(&v1.PersistentVolume{})
	assert.Error(t, err)
}

func TestListPVCsUsedByVM(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := fake.NewClientset(
		usedByTestPVC("ns1", "used-by-a", map[string]string{attachintent.UsedByVMPrefix + "vm-a": ""}),
		usedByTestPVC("ns1", "used-by-a-and-b", map[string]string{
			attachintent.UsedByVMPrefix + "vm-a": "", attachintent.UsedByVMPrefix + "vm-b": ""}),
		usedByTestPVC("ns1", "used-by-b", map[string]string{attachintent.UsedByVMPrefix + "vm-b": ""}),
		usedByTestPVC("ns2", "other-namespace", map[string]string{attachintent.UsedByVMPrefix + "vm-a": ""}),
		usedByTestPVC("ns1", "unused", nil),
	)
	factory := informers.NewSharedInformerFactory(client, 0)
	manager := k8s.NewInformerFromFactory(ctx, client, factory)
	co := &K8sOrchestrator{k8sClient: client, informerManager: manager,
		clusterFlavor: cnstypes.CnsClusterFlavorWorkload}

	_, err := co.ListPVCsUsedByVM(ctx, "ns1", "vm-a")
	assert.ErrorContains(t, err, "not registered")

	require.NoError(t, manager.AddPVCIndexers(cache.Indexers{pvcUsedByVMIndex: pvcUsedByVMIndexFunc}))
	_, err = co.ListPVCsUsedByVM(ctx, "ns1", "vm-a")
	assert.ErrorContains(t, err, "not synced")

	factory.Start(ctx.Done())
	require.True(t, cache.WaitForCacheSync(ctx.Done(), manager.GetPVCInformer().HasSynced))
	client.ClearActions()

	pvcs, err := co.ListPVCsUsedByVM(ctx, "ns1", "vm-a")
	require.NoError(t, err)
	names := make([]string, 0, len(pvcs))
	for _, pvc := range pvcs {
		names = append(names, pvc.Name)
	}
	assert.ElementsMatch(t, []string{"used-by-a", "used-by-a-and-b"}, names)

	pvcs, err = co.ListPVCsUsedByVM(ctx, "ns1", "vm-unknown")
	require.NoError(t, err)
	assert.Empty(t, pvcs)
	assert.Empty(t, client.Actions(), "the lookup is served from the cache")
}
