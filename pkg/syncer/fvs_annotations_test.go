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

	"github.com/stretchr/testify/require"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	fvsapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume"
	fvv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
)

const (
	fvsAnnKeyA       = "fvs.vcf.broadcom.com/a"
	fvsAnnKeyB       = "fvs.vcf.broadcom.com/b"
	fvsAnnCreatedBy  = "fvs.vcf.broadcom.com/created-by"
	fvsAnnRecord     = "csi.vsphere.volume/propagated-fvs-annotations"
	fvsAnnPVCNS      = "app-ns"
	fvsAnnPVCName    = "rwx-pvc"
	fvsAnnPVCUID     = "cccccccc-cccc-cccc-cccc-cccccccccccc"
	fvsAnnInstanceNS = "inst-ns"
	fvsAnnSVNS       = "sv-ns"
	fvsAnnSVPVCName  = "cluster-uid-" + fvsAnnPVCUID
)

type annotations = map[string]string

// fvsAnnFixture is one FVS volume as seen by the syncer of either cluster: a PV and PVC in the informer
// caches, the Supervisor PVC (guest) and the FileVolume CR (Supervisor) that annotations propagate to.
type fvsAnnFixture struct {
	pvc    *v1.PersistentVolumeClaim
	pv     *v1.PersistentVolume
	pvcs   cache.Indexer
	syncer *metadataSyncInformer
	flavor cnstypes.CnsClusterFlavor
}

// newFVSAnnFixture returns a fixture whose PVC has the annotations source, and whose propagation target has
// the annotations target.
func newFVSAnnFixture(t *testing.T, flavor cnstypes.CnsClusterFlavor, source, target annotations) *fvsAnnFixture {
	t.Helper()
	withFVSEnabled(t, true)
	prev := getSupervisorNamespace
	getSupervisorNamespace = func(context.Context) (string, error) { return fvsAnnSVNS, nil }
	t.Cleanup(func() { getSupervisorNamespace = prev })

	handle := common.FVSVolumeIDPrefix + fvsAnnInstanceNS + ":" + fvsAnnPVCUID
	if flavor == cnstypes.CnsClusterFlavorGuest {
		handle = fvsAnnSVPVCName
	}
	pvc := makePVCWithSC(fvsAnnPVCName, fvsAnnPVCNS, common.StorageClassVsanFileServicePolicy)
	pvc.UID = fvsAnnPVCUID
	pvc.Annotations = source
	pvc.Spec.VolumeName = "pv-1"
	pvc.Status.Phase = v1.ClaimBound
	pv := makePVWithSC("pv-1", common.StorageClassVsanFileServicePolicy, handle)
	pv.Spec.CSI.Driver = csitypes.Name
	pv.Spec.ClaimRef = &v1.ObjectReference{Namespace: pvc.Namespace, Name: pvc.Name, UID: pvc.UID}
	pv.Status.Phase = v1.VolumeBound

	pvs := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	require.NoError(t, pvs.Add(pv))
	pvcs := cache.NewIndexer(cache.MetaNamespaceKeyFunc,
		cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	require.NoError(t, pvcs.Add(pvc))

	scheme := runtime.NewScheme()
	require.NoError(t, fvsapis.AddToScheme(scheme))
	return &fvsAnnFixture{
		pvc:    pvc,
		pv:     pv,
		pvcs:   pvcs,
		flavor: flavor,
		syncer: &metadataSyncInformer{
			clusterFlavor: flavor,
			pvLister:      corelisters.NewPersistentVolumeLister(pvs),
			pvcLister:     corelisters.NewPersistentVolumeClaimLister(pvcs),
			supervisorClient: k8sfake.NewClientset(&v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Namespace: fvsAnnSVNS, Name: fvsAnnSVPVCName, Annotations: target}}),
			fileVolumeClient: ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(
				&fvv1alpha1.FileVolume{ObjectMeta: metav1.ObjectMeta{
					Namespace: fvsAnnInstanceNS, Name: fvsAnnPVCUID, Annotations: target}}).Build(),
		},
	}
}

// targetAnnotations reads the annotations of the object the PVC propagates to.
func (f *fvsAnnFixture) targetAnnotations(t *testing.T) annotations {
	t.Helper()
	if f.flavor == cnstypes.CnsClusterFlavorGuest {
		pvc, err := f.syncer.supervisorClient.CoreV1().PersistentVolumeClaims(fvsAnnSVNS).Get(
			context.Background(), fvsAnnSVPVCName, metav1.GetOptions{})
		require.NoError(t, err)
		return pvc.Annotations
	}
	fv := &fvv1alpha1.FileVolume{}
	require.NoError(t, f.syncer.fileVolumeClient.Get(context.Background(),
		client.ObjectKey{Namespace: fvsAnnInstanceNS, Name: fvsAnnPVCUID}, fv))
	return fv.Annotations
}

// TestPVCUpdated_PropagatesFVSAnnotations drives pvcUpdated with updates that leave the labels unchanged, on
// both hops: guest PVC to Supervisor PVC, and Supervisor PVC to FileVolume.
func TestPVCUpdated_PropagatesFVSAnnotations(t *testing.T) {
	tests := []struct {
		name     string
		old, new annotations
		oldPhase v1.PersistentVolumeClaimPhase
		target   annotations
		mutate   func(f *fvsAnnFixture)
		want     annotations
	}{
		{
			name:   "added",
			new:    annotations{fvsAnnKeyA: "1", "other": "x"},
			target: annotations{fvsAnnCreatedBy: "csi"},
			want:   annotations{fvsAnnCreatedBy: "csi", fvsAnnKeyA: "1", fvsAnnRecord: fvsAnnKeyA},
		},
		{
			name:   "removed, keeping a key set by the File Volume Service",
			old:    annotations{fvsAnnKeyA: "1"},
			target: annotations{fvsAnnKeyA: "1", fvsAnnKeyB: "service", fvsAnnRecord: fvsAnnKeyA},
			want:   annotations{fvsAnnKeyB: "service"},
		},
		{
			name:     "changed during provisioning, seen when the PVC becomes Bound",
			old:      annotations{fvsAnnKeyA: "2"},
			new:      annotations{fvsAnnKeyA: "2"},
			oldPhase: v1.ClaimPending,
			target:   annotations{fvsAnnKeyA: "1", fvsAnnRecord: fvsAnnKeyA},
			want:     annotations{fvsAnnKeyA: "2", fvsAnnRecord: fvsAnnKeyA},
		},
		{
			name:   "feature disabled",
			new:    annotations{fvsAnnKeyA: "1"},
			target: annotations{"other": "x"},
			mutate: func(*fvsAnnFixture) { IsVsanFileVolumeServiceEnabled = false },
			want:   annotations{"other": "x"},
		},
		{
			name:   "not an FVS volume",
			new:    annotations{fvsAnnKeyA: "1"},
			target: annotations{"other": "x"},
			mutate: func(f *fvsAnnFixture) {
				sc := "other-sc"
				f.pvc.Spec.StorageClassName = &sc
				if f.flavor == cnstypes.CnsClusterFlavorWorkload {
					f.pv.Spec.CSI.VolumeHandle = "file:legacy"
				}
			},
			want: annotations{"other": "x"},
		},
	}
	for _, flavor := range []cnstypes.CnsClusterFlavor{
		cnstypes.CnsClusterFlavorGuest, cnstypes.CnsClusterFlavorWorkload} {
		for _, tt := range tests {
			t.Run(string(flavor)+"/"+tt.name, func(t *testing.T) {
				f := newFVSAnnFixture(t, flavor, tt.new, tt.target)
				if tt.mutate != nil {
					tt.mutate(f)
				}
				oldPvc := f.pvc.DeepCopy()
				oldPvc.Annotations = tt.old
				if tt.oldPhase != "" {
					oldPvc.Status.Phase = tt.oldPhase
				}
				pvcUpdated(oldPvc, f.pvc, f.syncer)
				require.Equal(t, tt.want, f.targetAnnotations(t))
			})
		}
	}
}

// TestSyncFVSAnnotationsOnPVCUpdate_UnrelatedUpdate verifies that updates of a Bound PVC that do not touch the
// propagated annotations make no API calls.
func TestSyncFVSAnnotationsOnPVCUpdate_UnrelatedUpdate(t *testing.T) {
	f := newFVSAnnFixture(t, cnstypes.CnsClusterFlavorGuest, annotations{fvsAnnKeyA: "1", "other": "y"}, nil)
	oldPvc := f.pvc.DeepCopy()
	oldPvc.Annotations["other"] = "x"
	syncFVSAnnotationsOnPVCUpdate(context.Background(), oldPvc, f.pvc, f.pv, f.syncer)
	require.Empty(t, f.syncer.supervisorClient.(*k8sfake.Clientset).Actions())
}

func TestReconcileFVSAnnotations(t *testing.T) {
	ctx := context.Background()
	const flavor = cnstypes.CnsClusterFlavorWorkload
	want := annotations{fvsAnnKeyA: "1", fvsAnnRecord: fvsAnnKeyA}

	t.Run("repairs a missed update despite another volume failing", func(t *testing.T) {
		f := newFVSAnnFixture(t, flavor, annotations{fvsAnnKeyA: "1"}, nil)
		broken := f.pv.DeepCopy()
		broken.Name = "pv-0"
		broken.Spec.CSI.VolumeHandle = common.FVSVolumeIDPrefix + fvsAnnInstanceNS + ":missing"
		pvs := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
		require.NoError(t, pvs.Add(broken))
		require.NoError(t, pvs.Add(f.pv))
		f.syncer.pvLister = corelisters.NewPersistentVolumeLister(pvs)
		reconcileFVSAnnotations(ctx, f.syncer)
		require.Equal(t, want, f.targetAnnotations(t))
	})
	t.Run("skips a recreated PVC", func(t *testing.T) {
		f := newFVSAnnFixture(t, flavor, annotations{fvsAnnKeyA: "1"}, nil)
		f.pv.Spec.ClaimRef.UID = k8stypes.UID("another-uid")
		reconcileFVSAnnotations(ctx, f.syncer)
		require.Empty(t, f.targetAnnotations(t))
	})
	t.Run("skips a PVC missing from the cache", func(t *testing.T) {
		f := newFVSAnnFixture(t, flavor, annotations{fvsAnnKeyA: "1"}, nil)
		require.NoError(t, f.pvcs.Delete(f.pvc))
		reconcileFVSAnnotations(ctx, f.syncer)
		require.Empty(t, f.targetAnnotations(t))
	})
}

func TestApplyGuestFVSAnnotations(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name   string
		mutate func(t *testing.T, f *fvsAnnFixture)
		want   bool
	}{
		{name: "FVS PVC", want: true},
		{name: "feature disabled", mutate: func(*testing.T, *fvsAnnFixture) {
			IsVsanFileVolumeServiceEnabled = false
		}},
		{name: "not an FVS PVC", mutate: func(_ *testing.T, f *fvsAnnFixture) {
			sc := "other-sc"
			f.pvc.Spec.StorageClassName = &sc
		}},
		{name: "recreated PVC", mutate: func(_ *testing.T, f *fvsAnnFixture) {
			f.pv.Spec.ClaimRef.UID = k8stypes.UID("another-uid")
		}},
		{name: "PVC missing from the cache", mutate: func(t *testing.T, f *fvsAnnFixture) {
			require.NoError(t, f.pvcs.Delete(f.pvc))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFVSAnnFixture(t, cnstypes.CnsClusterFlavorGuest, annotations{fvsAnnKeyA: "1"}, nil)
			if tt.mutate != nil {
				tt.mutate(t, f)
			}
			svPVC := &v1.PersistentVolumeClaim{}
			require.Equal(t, tt.want, applyGuestFVSAnnotations(ctx, f.syncer, f.pv, svPVC))
			if tt.want {
				require.Equal(t, annotations{fvsAnnKeyA: "1", fvsAnnRecord: fvsAnnKeyA}, svPVC.Annotations)
				require.False(t, applyGuestFVSAnnotations(ctx, f.syncer, f.pv, svPVC), "second pass must be a no-op")
			} else {
				require.Empty(t, svPVC.Annotations)
			}
		})
	}
}
