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

package cnsnodevmattachment

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/soap"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1a1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/pvclock"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	cnsoptypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	legacyTestNodeUUID = "4237a1b2-1111-2222-3333-444455556666"
	legacyTestPVCName  = "test-pvc"
	legacyTestNS       = "test-ns"
)

// patchRecorder records, in order, the PVC writes made through the controller-runtime client (the finalizer)
// and through the client-go clientset (the usedby-legacy annotation).
type patchRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (p *patchRecorder) add(call string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, call)
}

func (p *patchRecorder) get() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.calls...)
}

// legacyKeyFixture holds a PVC in two fake API servers: the controller-runtime fake that the controller reads
// and patches finalizers through, and the client-go fake that annotation patches go to.
type legacyKeyFixture struct {
	crClient  client.Client
	clientset *k8sfake.Clientset
	recorder  *patchRecorder
}

func newLegacyKeyFixture(t *testing.T, annotations map[string]string, finalizers []string,
	extraObjects ...client.Object) *legacyKeyFixture {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, v1.AddToScheme(s))
	gv := schema.GroupVersion{Group: "cns.vmware.com", Version: "v1alpha1"}
	s.AddKnownTypes(gv, &v1a1.CnsNodeVmAttachment{})
	metav1.AddToGroupVersion(s, gv)
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: legacyTestPVCName, Namespace: legacyTestNS, Annotations: annotations, Finalizers: finalizers}}

	rec := &patchRecorder{}
	objects := append([]client.Object{pvc.DeepCopy()}, extraObjects...)
	base := fake.NewClientBuilder().WithScheme(s).WithObjects(objects...).Build()
	crClient := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch,
			opts ...client.PatchOption) error {
			rec.add("finalizer-patch")
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	clientset := k8sfake.NewClientset(pvc.DeepCopy())
	clientset.PrependReactor("patch", "persistentvolumeclaims",
		func(action k8stesting.Action) (bool, runtime.Object, error) {
			rec.add("annotation-patch")
			return false, nil, nil
		})
	return &legacyKeyFixture{crClient: crClient, clientset: clientset, recorder: rec}
}

func (f *legacyKeyFixture) pvcAnnotations(t *testing.T) map[string]string {
	t.Helper()
	pvc, err := f.clientset.CoreV1().PersistentVolumeClaims(legacyTestNS).Get(context.Background(),
		legacyTestPVCName, metav1.GetOptions{})
	require.NoError(t, err)
	return pvc.Annotations
}

func (f *legacyKeyFixture) pvcFinalizers(t *testing.T) []string {
	t.Helper()
	pvc := &v1.PersistentVolumeClaim{}
	require.NoError(t, f.crClient.Get(context.Background(),
		client.ObjectKey{Namespace: legacyTestNS, Name: legacyTestPVCName}, pvc))
	return pvc.Finalizers
}

func legacyKeyForTest(t *testing.T) string {
	t.Helper()
	key, err := attachintent.UsedByLegacyKey(legacyTestNodeUUID)
	require.NoError(t, err)
	return key
}

// TestRemoveFinalizerFromPVCRemovesLegacyUsedByKey checks what removeFinalizerFromPVC does with the
// usedby-legacy annotation of the detached attachment.
func TestRemoveFinalizerFromPVCRemovesLegacyUsedByKey(t *testing.T) {
	ctx := context.Background()
	key := legacyKeyForTest(t)
	otherLegacyKey := attachintent.UsedByLegacyPrefix + "another-bios-uuid"
	vmKey := attachintent.UsedByVMPrefix + "some-instance-uuid"
	finalizers := []string{cnsoptypes.CNSPvcFinalizer}

	tests := []struct {
		name              string
		annotations       map[string]string
		nodeUUID          string
		wantCalls         []string
		wantKeyGone       bool
		wantOtherKeptKeys []string
		wantFinalizerGone bool
	}{
		{
			name:              "key present: key is removed first, then the finalizer",
			annotations:       map[string]string{key: "dependent_persistent,vks-node"},
			nodeUUID:          legacyTestNodeUUID,
			wantCalls:         []string{"annotation-patch", "finalizer-patch"},
			wantKeyGone:       true,
			wantFinalizerGone: true,
		},
		{
			name:              "key present with another VM's usedby-vm key: key removed, finalizer kept",
			annotations:       map[string]string{key: "dependent_persistent", vmKey: "independent_persistent"},
			nodeUUID:          legacyTestNodeUUID,
			wantCalls:         []string{"annotation-patch"},
			wantKeyGone:       true,
			wantOtherKeptKeys: []string{vmKey},
			wantFinalizerGone: false,
		},
		{
			name:              "key of another node is left alone",
			annotations:       map[string]string{otherLegacyKey: "dependent_persistent"},
			nodeUUID:          legacyTestNodeUUID,
			wantCalls:         []string{"finalizer-patch"},
			wantOtherKeptKeys: []string{otherLegacyKey},
			wantFinalizerGone: true,
		},
		{
			name:              "no key: no annotation patch",
			annotations:       map[string]string{"other": "value"},
			nodeUUID:          legacyTestNodeUUID,
			wantCalls:         []string{"finalizer-patch"},
			wantOtherKeptKeys: []string{"other"},
			wantFinalizerGone: true,
		},
		{
			name:              "empty node UUID: nothing to remove, finalizer still removed",
			annotations:       map[string]string{key: "dependent_persistent"},
			nodeUUID:          "",
			wantCalls:         []string{"finalizer-patch"},
			wantOtherKeptKeys: []string{key},
			wantFinalizerGone: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newLegacyKeyFixture(t, tc.annotations, finalizers)
			pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
				Name: legacyTestPVCName, Namespace: legacyTestNS}}

			faultType, err := removeFinalizerFromPVC(ctx, f.crClient, f.crClient, f.clientset, pvc, tc.nodeUUID)
			require.NoError(t, err)
			assert.Empty(t, faultType)

			assert.Equal(t, tc.wantCalls, f.recorder.get())
			annotations := f.pvcAnnotations(t)
			if tc.wantKeyGone {
				assert.NotContains(t, annotations, key)
			}
			for _, k := range tc.wantOtherKeptKeys {
				assert.Contains(t, annotations, k)
			}
			if tc.wantFinalizerGone {
				assert.NotContains(t, f.pvcFinalizers(t), cnsoptypes.CNSPvcFinalizer)
			} else {
				assert.Contains(t, f.pvcFinalizers(t), cnsoptypes.CNSPvcFinalizer)
			}
		})
	}
}

// TestRemoveFinalizerFromPVCKeepsFinalizerWhenKeyRemovalFails checks that a failed annotation removal returns
// an error and leaves the finalizer, so the detach is retried and the key is never left behind.
func TestRemoveFinalizerFromPVCKeepsFinalizerWhenKeyRemovalFails(t *testing.T) {
	ctx := context.Background()
	key := legacyKeyForTest(t)
	f := newLegacyKeyFixture(t, map[string]string{key: "dependent_persistent"},
		[]string{cnsoptypes.CNSPvcFinalizer})
	f.clientset.PrependReactor("patch", "persistentvolumeclaims",
		func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("api server unavailable")
		})
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: legacyTestPVCName, Namespace: legacyTestNS}}

	faultType, err := removeFinalizerFromPVC(ctx, f.crClient, f.crClient, f.clientset, pvc, legacyTestNodeUUID)

	require.Error(t, err)
	assert.NotEmpty(t, faultType)
	assert.NotContains(t, f.recorder.get(), "finalizer-patch")
	assert.Contains(t, f.pvcFinalizers(t), cnsoptypes.CNSPvcFinalizer)
	assert.Contains(t, f.pvcAnnotations(t), key)
}

// TestRemoveFinalizerFromPVCLegacyKeyPatchNotFound checks that a PVC that disappears between the read and the
// annotation patch is not an error.
func TestRemoveFinalizerFromPVCLegacyKeyPatchNotFound(t *testing.T) {
	ctx := context.Background()
	key := legacyKeyForTest(t)
	f := newLegacyKeyFixture(t, map[string]string{key: "dependent_persistent"}, nil)
	f.clientset.PrependReactor("patch", "persistentvolumeclaims",
		func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "persistentvolumeclaims"},
				legacyTestPVCName)
		})
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: legacyTestPVCName, Namespace: legacyTestNS}}

	_, err := removeFinalizerFromPVC(ctx, f.crClient, f.crClient, f.clientset, pvc, legacyTestNodeUUID)
	assert.NoError(t, err)
}

// TestRemoveFinalizerFromPVCWaitsForPVCLock checks that a usedby-legacy key written by another writer that holds
// the PVC lock (the backfill) is removed too: the removal waits for the lock and then reads the PVC again.
func TestRemoveFinalizerFromPVCWaitsForPVCLock(t *testing.T) {
	ctx := context.Background()
	key := legacyKeyForTest(t)
	// The PVC does not have the key yet, the "backfill" writes it while it holds the lock.
	f := newLegacyKeyFixture(t, nil, []string{cnsoptypes.CNSPvcFinalizer})
	pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: legacyTestPVCName, Namespace: legacyTestNS}}

	unlock := pvclock.LockPVC(ctx, legacyTestNS, legacyTestPVCName)
	done := make(chan error, 1)
	go func() {
		_, err := removeFinalizerFromPVC(ctx, f.crClient, f.crClient, f.clientset, pvc, legacyTestNodeUUID)
		done <- err
	}()

	// While the lock is held, the removal must not have touched the PVC.
	select {
	case <-done:
		t.Fatal("removeFinalizerFromPVC returned while the PVC lock was held")
	case <-time.After(200 * time.Millisecond):
	}
	assert.Empty(t, f.recorder.get())

	// The writer adds the key to both fakes, then releases the lock.
	stored := &v1.PersistentVolumeClaim{}
	require.NoError(t, f.crClient.Get(ctx, client.ObjectKey{Namespace: legacyTestNS, Name: legacyTestPVCName}, stored))
	stored.Annotations = map[string]string{key: "dependent_persistent"}
	require.NoError(t, f.crClient.Update(ctx, stored))
	_, err := f.clientset.CoreV1().PersistentVolumeClaims(legacyTestNS).Update(ctx, stored.DeepCopy(),
		metav1.UpdateOptions{})
	require.NoError(t, err)
	f.recorder.mu.Lock()
	f.recorder.calls = nil
	f.recorder.mu.Unlock()
	unlock()

	require.NoError(t, <-done)
	assert.Equal(t, []string{"annotation-patch", "finalizer-patch"}, f.recorder.get())
	assert.NotContains(t, f.pvcAnnotations(t), key)
	assert.NotContains(t, f.pvcFinalizers(t), cnsoptypes.CNSPvcFinalizer)
}

// detachVolumeManager is a volume manager whose DetachVolume returns the configured error.
type detachVolumeManager struct {
	unittestcommon.MockVolumeManager
	detachErr error
}

func (m *detachVolumeManager) DetachVolume(ctx context.Context, vm *cnsvsphere.VirtualMachine,
	volumeID string) (string, error) {
	return "", m.detachErr
}

// TestReconcileDetachRemovesLegacyUsedByKey runs Reconcile on a CnsNodeVmAttachment that is being deleted, for
// each way the controller finishes a detach, and checks that the usedby-legacy key and the PVC finalizer are
// both gone afterwards.
func TestReconcileDetachRemovesLegacyUsedByKey(t *testing.T) {
	moFault := &soap.Fault{Code: "ServerFaultCode", String: "managed object not found"}
	moFault.Detail.Fault = vimtypes.ManagedObjectNotFound{
		Obj: vimtypes.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"}}
	moNotFound := soap.WrapSoapFault(moFault)

	tests := []struct {
		name          string
		vmLookupErr   error
		detachErr     error
		wantRequeue   bool
		wantKeyGone   bool
		wantFinalGone bool
	}{
		{name: "detach succeeds", wantKeyGone: true, wantFinalGone: true},
		{name: "VM is already gone from vCenter and has no VM CR",
			vmLookupErr: cnsvsphere.ErrVMNotFound, wantKeyGone: true, wantFinalGone: true},
		{name: "detach finds the VM managed object gone", detachErr: moNotFound,
			wantKeyGone: true, wantFinalGone: true},
		{name: "detach fails: key and finalizer stay, detach is retried",
			detachErr: errors.New("detach failed"), wantRequeue: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			key := legacyKeyForTest(t)

			s := scheme.Scheme
			now := metav1.NewTime(time.Now())
			instance := &v1a1.CnsNodeVmAttachment{
				ObjectMeta: metav1.ObjectMeta{Name: "att", Namespace: legacyTestNS, DeletionTimestamp: &now,
					Finalizers: []string{cnsoptypes.CNSFinalizer}},
				Spec: v1a1.CnsNodeVmAttachmentSpec{NodeUUID: legacyTestNodeUUID, VolumeName: legacyTestPVCName},
				Status: v1a1.CnsNodeVmAttachmentStatus{Attached: true,
					AttachmentMetadata: map[string]string{v1a1.AttributeCnsVolumeID: "vol-1"}},
			}
			f := newLegacyKeyFixture(t, map[string]string{key: "dependent_persistent,vks-node"},
				[]string{cnsoptypes.CNSPvcFinalizer}, instance)

			pvc := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: legacyTestPVCName,
				Namespace: legacyTestNS, Annotations: map[string]string{key: "dependent_persistent,vks-node"},
				Finalizers: []string{cnsoptypes.CNSPvcFinalizer}}}
			fakeCOIf, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
			require.NoError(t, err)
			fakeCO, ok := fakeCOIf.(*unittestcommon.FakeK8SOrchestrator)
			require.True(t, ok)
			origCO := commonco.ContainerOrchestratorUtility
			commonco.ContainerOrchestratorUtility = fakeCO
			defer func() { commonco.ContainerOrchestratorUtility = origCO }()
			fakeCO.SetPVCs([]*v1.PersistentVolumeClaim{pvc})

			backOffDuration = make(map[k8stypes.NamespacedName]time.Duration)
			vmClientScheme := runtime.NewScheme()
			require.NoError(t, vmoperatortypes.AddToScheme(vmClientScheme))
			r := &ReconcileCnsNodeVMAttachment{
				client:           f.crClient,
				apiReader:        f.crClient,
				k8sClient:        f.clientset,
				scheme:           s,
				vmOperatorClient: fake.NewClientBuilder().WithScheme(vmClientScheme).Build(),
				recorder:         record.NewFakeRecorder(1024),
				volumeManager:    &detachVolumeManager{detachErr: tc.detachErr},
				configInfo: config.NewConfigurationInfo(&config.Config{
					VirtualCenter: map[commontypes.FQDN]*config.VirtualCenterConfig{
						commontypes.NewFQDN("test-vc"): {Datacenters: "dc-1", VCenterPort: "443"}}}),
			}

			origVC, origConnect, origDC, origVM := getVirtualCenterInstance, connectToVCenter,
				createDatacenterFromVC, getVMByUUIDFromVCenter
			defer func() {
				getVirtualCenterInstance, connectToVCenter = origVC, origConnect
				createDatacenterFromVC, getVMByUUIDFromVCenter = origDC, origVM
			}()
			getVirtualCenterInstance = func(context.Context, *cnsvsphere.VirtualCenterConfig,
				bool) (*cnsvsphere.VirtualCenter, error) {
				return &cnsvsphere.VirtualCenter{}, nil
			}
			connectToVCenter = func(context.Context, *cnsvsphere.VirtualCenter) error { return nil }
			createDatacenterFromVC = func(context.Context, *cnsvsphere.VirtualCenter, string,
				string) (*cnsvsphere.Datacenter, error) {
				return &cnsvsphere.Datacenter{}, nil
			}
			getVMByUUIDFromVCenter = func(context.Context, *cnsvsphere.Datacenter,
				string) (*cnsvsphere.VirtualMachine, error) {
				if tc.vmLookupErr != nil {
					return nil, tc.vmLookupErr
				}
				return &cnsvsphere.VirtualMachine{VirtualMachine: object.NewVirtualMachine(nil,
					vimtypes.ManagedObjectReference{Type: "VirtualMachine", Value: "vm-1"})}, nil
			}

			result, err := r.Reconcile(ctx, reconcile.Request{
				NamespacedName: k8stypes.NamespacedName{Name: "att", Namespace: legacyTestNS}})
			require.NoError(t, err)
			assert.Equal(t, tc.wantRequeue, result.RequeueAfter > 0)

			if tc.wantKeyGone {
				assert.NotContains(t, f.pvcAnnotations(t), key)
			} else {
				assert.Contains(t, f.pvcAnnotations(t), key)
			}
			if tc.wantFinalGone {
				assert.NotContains(t, f.pvcFinalizers(t), cnsoptypes.CNSPvcFinalizer)
				// The key patch comes before the finalizer patch.
				assert.Equal(t, []string{"annotation-patch", "finalizer-patch"}, f.recorder.get())
			} else {
				assert.Contains(t, f.pvcFinalizers(t), cnsoptypes.CNSPvcFinalizer)
				assert.Empty(t, f.recorder.get())
			}
		})
	}
}
