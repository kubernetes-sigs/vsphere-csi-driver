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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
)

const (
	caseTestVolumeLower = "a1b2c3d4-0000-4000-8000-0123456789ab"
	caseTestVolumeUpper = "A1B2C3D4-0000-4000-8000-0123456789AB"
)

// volumeInfoCaseService has one existing CnsVolumeInfo and records deletes.
type volumeInfoCaseService struct {
	cnsvolumeinfo.VolumeInfoService
	list    []interface{}
	deleted []string
}

func (s *volumeInfoCaseService) ListAllVolumeInfos() []interface{} { return s.list }

func (s *volumeInfoCaseService) VolumeInfoCrExistsForVolume(context.Context, string) (bool, error) {
	return true, nil
}

func (s *volumeInfoCaseService) LiveVolumeInfoExists(context.Context, string) (bool, error) {
	return true, nil
}

func (s *volumeInfoCaseService) DeleteVolumeInfo(_ context.Context, volumeID string) error {
	s.deleted = append(s.deleted, volumeID)
	return nil
}

// A CnsVolumeInfo written by an older version has spec.volumeID in lower case, while the static PV
// spells its handle in capital letters. Full sync must see that the PV exists, and neither queue
// the CnsVolumeInfo for deletion nor delete it.
func TestVolumeInfoCRFullSyncMatchesPVHandleIgnoringCase(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	vc := commontypes.NewFQDN("test-vcenter")

	cvi := &cnsvolumeinfov1alpha1.CNSVolumeInfo{
		ObjectMeta: metav1.ObjectMeta{Name: caseTestVolumeLower},
		Spec: cnsvolumeinfov1alpha1.CNSVolumeInfoSpec{VolumeID: caseTestVolumeLower,
			VCenterServer: vc.String()},
	}
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(cvi)
	require.NoError(t, err)
	svc := &volumeInfoCaseService{list: []interface{}{&unstructured.Unstructured{Object: obj}}}
	savedService := volumeInfoService
	volumeInfoService = svc
	t.Cleanup(func() { volumeInfoService = savedService })

	pv := &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "static-pv"},
		Spec: v1.PersistentVolumeSpec{PersistentVolumeSource: v1.PersistentVolumeSource{
			CSI: &v1.CSIPersistentVolumeSource{VolumeHandle: caseTestVolumeUpper},
		}},
	}
	savedGetPVs := getPVsInBoundAvailableOrReleased
	getPVsInBoundAvailableOrReleased = func(context.Context, *metadataSyncInformer) ([]*v1.PersistentVolume, error) {
		return []*v1.PersistentVolume{pv}, nil
	}
	t.Cleanup(func() { getPVsInBoundAvailableOrReleased = savedGetPVs })

	savedDeletionMap := volumeInfoCrDeletionMap
	volumeInfoCrDeletionMap = map[commontypes.FQDN]map[string]bool{vc: {}}
	t.Cleanup(func() { volumeInfoCrDeletionMap = savedDeletionMap })

	ms := &metadataSyncInformer{
		clusterFlavor: cnstypes.CnsClusterFlavorVanilla,
		configInfo: cnsconfig.NewConfigurationInfo(&cnsconfig.Config{
			VirtualCenter: map[commontypes.FQDN]*cnsconfig.VirtualCenterConfig{vc: {}},
		}),
	}

	// Two cycles: the first would queue the CR, the second would delete it.
	volumeInfoCRFullSync(ctx, ms, vc)
	volumeInfoCRFullSync(ctx, ms, vc)

	assert.Empty(t, volumeInfoCrDeletionMap[vc], "the CR of an existing PV must not be queued for deletion")
	assert.Empty(t, svc.deleted, "the CR of an existing PV must not be deleted")
}

// A CnsVolumeInfo with spec.volumeID in capital letters is found under the lowercase ID that CNS
// returns, so its snapshot size is checked.
func TestListVolumeInfosByVolumeIDUsesCanonicalKey(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(preReadCVI(caseTestVolumeUpper, "3", 5))
	require.NoError(t, err)
	useSnapshotDetailsService(t, &snapshotDetailsService{list: []interface{}{
		&unstructured.Unstructured{Object: obj},
	}})

	got := listVolumeInfosByVolumeID(ctx)

	require.Contains(t, got, caseTestVolumeLower)
	assert.Equal(t, caseTestVolumeUpper, got[caseTestVolumeLower].Spec.VolumeID,
		"the CR itself is not changed, only the key")
}
