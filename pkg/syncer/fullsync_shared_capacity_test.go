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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"k8s.io/apimachinery/pkg/api/resource"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
)

// sharedCapacityService records the CnsVolumeInfo patches.
type sharedCapacityService struct {
	cnsvolumeinfo.VolumeInfoService
	patches map[string]string
	failFor string
}

func (s *sharedCapacityService) PatchVolumeInfo(_ context.Context, volumeID string, patch []byte, _ int) error {
	if volumeID == s.failFor {
		return errors.New("patch failed")
	}
	s.patches[volumeID] = string(patch)
	return nil
}

func useSharedCapacityService(t *testing.T, s *sharedCapacityService) {
	t.Helper()
	saved := volumeInfoService
	volumeInfoService = s
	t.Cleanup(func() { volumeInfoService = saved })
}

// linkedCloneInfo returns a CnsVolumeInfo. sharedMb < 0 means no stored shared capacity.
func linkedCloneInfo(volumeID string, linked bool, sharedMb int64) *cnsvolumeinfov1alpha1.CNSVolumeInfo {
	cvi := &cnsvolumeinfov1alpha1.CNSVolumeInfo{
		Spec: cnsvolumeinfov1alpha1.CNSVolumeInfoSpec{VolumeID: volumeID, IsLinkedClone: linked},
	}
	if sharedMb >= 0 {
		cvi.Spec.SharedCapacity = resource.NewQuantity(sharedMb*common.MbInBytes, resource.BinarySI)
	}
	return cvi
}

func cnsSharedVolume(volumeID string, sharedMb *int64) cnstypes.CnsVolume {
	return cnstypes.CnsVolume{
		VolumeId:             cnstypes.CnsVolumeId{Id: volumeID},
		BackingObjectDetails: &cnstypes.CnsBlockBackingDetails{SharedCapacityInMb: sharedMb},
	}
}

func TestValidateAndCorrectVolumeInfoSharedCapacity(t *testing.T) {
	mb := func(v int64) *int64 { return &v }
	fileVolume := cnstypes.CnsVolume{
		VolumeId:             cnstypes.CnsVolumeId{Id: "vol"},
		BackingObjectDetails: &cnstypes.CnsVsanFileShareBackingDetails{},
	}
	shared := cnsSharedVolume("vol", mb(6))
	cleared := cnsSharedVolume("vol", mb(-1))
	unreported := cnsSharedVolume("vol", nil)

	tests := []struct {
		name      string
		disabled  bool
		cvi       *cnsvolumeinfov1alpha1.CNSVolumeInfo
		cnsVolume *cnstypes.CnsVolume
		want      map[string]string
	}{
		{
			name: "linked clone gets the value", cvi: linkedCloneInfo("vol", true, -1), cnsVolume: &shared,
			want: map[string]string{"vol": `{"spec":{"sharedcapacity":"6Mi"}}`},
		},
		{
			name: "no longer shared clears the value", cvi: linkedCloneInfo("vol", true, 6), cnsVolume: &cleared,
			want: map[string]string{"vol": `{"spec":{"sharedcapacity":"0"}}`},
		},
		{name: "already in sync", cvi: linkedCloneInfo("vol", true, 6), cnsVolume: &shared},
		{name: "not reported by CNS", cvi: linkedCloneInfo("vol", true, 6), cnsVolume: &unreported},
		{name: "not a linked clone", cvi: linkedCloneInfo("vol", false, -1), cnsVolume: &shared},
		{name: "volume not returned by CNS", cvi: linkedCloneInfo("vol", true, 6)},
		{name: "not a block volume", cvi: linkedCloneInfo("vol", true, 6), cnsVolume: &fileVolume},
		{name: "feature disabled", disabled: true, cvi: linkedCloneInfo("vol", true, -1), cnsVolume: &shared},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			setLinkedCloneSharedQuota(t, !test.disabled)
			service := &sharedCapacityService{patches: map[string]string{}}
			useSharedCapacityService(t, service)
			cnsVolumes := map[string]cnstypes.CnsVolume{}
			if test.cnsVolume != nil {
				cnsVolumes["vol"] = *test.cnsVolume
			}

			validateAndCorrectVolumeInfoSharedCapacity(logger.NewContextWithLogger(context.Background()), cnsVolumes,
				map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo{"vol": test.cvi})

			if test.want == nil {
				assert.Empty(t, service.patches)
				return
			}
			assert.Equal(t, test.want, service.patches)
		})
	}
}

// A failure for one volume does not stop the others.
func TestValidateAndCorrectVolumeInfoSharedCapacityContinuesAfterFailure(t *testing.T) {
	setLinkedCloneSharedQuota(t, true)
	service := &sharedCapacityService{patches: map[string]string{}, failFor: "vol-1"}
	useSharedCapacityService(t, service)
	mb := int64(6)

	validateAndCorrectVolumeInfoSharedCapacity(logger.NewContextWithLogger(context.Background()),
		map[string]cnstypes.CnsVolume{
			"vol-1": cnsSharedVolume("vol-1", &mb),
			"vol-2": cnsSharedVolume("vol-2", &mb),
		},
		map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo{
			"vol-1": linkedCloneInfo("vol-1", true, -1),
			"vol-2": linkedCloneInfo("vol-2", true, -1),
		})

	assert.Equal(t, map[string]string{"vol-2": `{"spec":{"sharedcapacity":"6Mi"}}`}, service.patches)
}

// Until CNS reports the parent of a linked clone (UBMCNS-2972), it must read as unknown, never as "no
// parent", which would release the protection of the source snapshot.
func TestLinkedCloneParentIsUnknown(t *testing.T) {
	mb := int64(6)
	for _, details := range []*cnstypes.CnsBlockBackingDetails{nil, {}, {SharedCapacityInMb: &mb}} {
		parentID, known := linkedCloneParentFromBacking(details)

		assert.False(t, known)
		assert.Empty(t, parentID)
	}
}
