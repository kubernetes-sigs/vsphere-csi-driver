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
	"errors"
	"strings"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsregistervolume/v1alpha1"
	storagepolicyusagev1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer"
)

const (
	quotaTestNamespace    = "quota-ns"
	quotaTestCRName       = "quota-crv"
	quotaTestStorageClass = "quota-sc"
	quotaTestVolumeID     = "quota-volume"
	quotaTestCapacity     = "10Gi"
)

// fakeQuotaVolumeInfoService holds the CnsVolumeInfos that the reconciler and
// the simulated full sync create.
type fakeQuotaVolumeInfoService struct {
	cnsvolumeinfo.VolumeInfoService
	infos     map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo
	getErr    error
	createErr error
	onCreate  func()
}

func (f *fakeQuotaVolumeInfoService) GetLiveVolumeInfo(_ context.Context, volumeID string) (
	*cnsvolumeinfov1alpha1.CNSVolumeInfo, error) {
	return f.infos[volumeID], f.getErr
}

func (f *fakeQuotaVolumeInfoService) CreateVolumeInfoWithPolicyInfo(_ context.Context, volumeID, _, _, _, _,
	_ string, _ *resource.Quantity, _ bool) error {
	if f.onCreate != nil {
		f.onCreate()
	}
	if f.createErr != nil {
		return f.createErr
	}
	if f.infos[volumeID] == nil {
		f.infos[volumeID] = &cnsvolumeinfov1alpha1.CNSVolumeInfo{}
	}
	return nil
}

type quotaFixture struct {
	r           *ReconcileCnsRegisterVolume
	spuClient   client.Client
	spuKey      types.NamespacedName
	volumeInfos *fakeQuotaVolumeInfoService
	// beforePatch runs before each StoragePolicyUsage patch; an error fails the patch.
	beforePatch func() error
	// afterPatch runs after each applied patch; an error simulates a lost response.
	afterPatch func() error
	// failMarker makes the write of StorageQuotaCharged fail.
	failMarker bool
}

// useFakeStoragePolicyUsage points f and the controller at a fake API server
// that holds one empty StoragePolicyUsage.
func (f *quotaFixture) useFakeStoragePolicyUsage(t *testing.T, namespace, storageClass string) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, storagepolicyusagev1alpha3.AddToScheme(scheme))
	f.spuKey = types.NamespacedName{Namespace: namespace,
		Name: storageClass + "-" + storagepolicyusagev1alpha3.NameSuffixForPVC}
	spu := &storagepolicyusagev1alpha3.StoragePolicyUsage{
		ObjectMeta: metav1.ObjectMeta{Name: f.spuKey.Name, Namespace: namespace}}
	f.spuClient = fake.NewClientBuilder().WithScheme(scheme).WithObjects(spu).WithStatusSubresource(spu).
		WithInterceptorFuncs(interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client,
			_ string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if f.beforePatch != nil {
				if err := f.beforePatch(); err != nil {
					return err
				}
			}
			if err := c.Status().Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			if f.afterPatch != nil {
				return f.afterPatch()
			}
			return nil
		}}).Build()
	prev := newCnsOperatorClientFn
	newCnsOperatorClientFn = func(context.Context) (client.Client, error) { return f.spuClient, nil }
	t.Cleanup(func() { newCnsOperatorClientFn = prev })
}

func newQuotaFixture(t *testing.T) *quotaFixture {
	t.Helper()
	f := &quotaFixture{volumeInfos: &fakeQuotaVolumeInfoService{
		infos: map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo{}}}
	f.useFakeStoragePolicyUsage(t, quotaTestNamespace, quotaTestStorageClass)

	scheme := runtime.NewScheme()
	scheme.AddKnownTypes(schema.GroupVersion{Group: "cnsoperator.vmware.com", Version: "v1alpha1"},
		&api.CnsRegisterVolume{}, &api.CnsRegisterVolumeList{})
	crv := &api.CnsRegisterVolume{ObjectMeta: metav1.ObjectMeta{Name: quotaTestCRName, Namespace: quotaTestNamespace}}
	crvClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(crv).WithStatusSubresource(crv).
		WithInterceptorFuncs(interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client,
			_ string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			data, err := patch.Data(obj)
			if err != nil {
				return err
			}
			if f.failMarker && strings.Contains(string(data), api.ConditionStorageQuotaCharged) {
				return errors.New("injected status patch failure")
			}
			return c.Status().Patch(ctx, obj, patch, opts...)
		}}).Build()
	f.r = &ReconcileCnsRegisterVolume{client: crvClient, scheme: scheme, recorder: record.NewFakeRecorder(10),
		volumeInfoService: f.volumeInfos}
	return f
}

// charge runs one pass of the charge on a fresh read of the CnsRegisterVolume,
// as every reconcile does.
func (f *quotaFixture) charge(t *testing.T, isRestore bool) error {
	t.Helper()
	return f.r.chargeStorageQuota(context.Background(), f.crv(t), quotaTestVolumeID, quotaTestStorageClass,
		resource.MustParse(quotaTestCapacity), isRestore)
}

// fullSync does what a full sync does for a Bound PV: it creates the missing
// CnsVolumeInfo and sets Used to the absolute total.
func (f *quotaFixture) fullSync(t *testing.T, volumeID, total string) {
	t.Helper()
	ctx := context.Background()
	if f.volumeInfos.infos[volumeID] == nil {
		f.volumeInfos.infos[volumeID] = &cnsvolumeinfov1alpha1.CNSVolumeInfo{}
	}
	spu := &storagepolicyusagev1alpha3.StoragePolicyUsage{}
	require.NoError(t, f.spuClient.Get(ctx, f.spuKey, spu))
	used := resource.MustParse(total)
	spu.Status.ResourceTypeLevelQuotaUsage = &storagepolicyusagev1alpha3.QuotaUsageDetails{Used: &used}
	require.NoError(t, f.spuClient.Status().Update(ctx, spu))
}

func (f *quotaFixture) crv(t *testing.T) *api.CnsRegisterVolume {
	t.Helper()
	crv := &api.CnsRegisterVolume{}
	require.NoError(t, f.r.client.Get(context.Background(),
		types.NamespacedName{Namespace: quotaTestNamespace, Name: quotaTestCRName}, crv))
	return crv
}

func (f *quotaFixture) requireUsed(t *testing.T, want string) {
	t.Helper()
	spu := &storagepolicyusagev1alpha3.StoragePolicyUsage{}
	require.NoError(t, f.spuClient.Get(context.Background(), f.spuKey, spu))
	got := resource.Quantity{}
	if usage := spu.Status.ResourceTypeLevelQuotaUsage; usage != nil && usage.Used != nil {
		got = *usage.Used
	}
	require.Zero(t, got.Cmp(resource.MustParse(want)), "Used is %s, want %s", got.String(), want)
}

// TestChargeStorageQuotaAfterFullSync is the regression test of UBMCNS-2973: the
// full sync creates the CnsVolumeInfo and counts the volume before the charge.
func TestChargeStorageQuotaAfterFullSync(t *testing.T) {
	f := newQuotaFixture(t)
	f.fullSync(t, quotaTestVolumeID, quotaTestCapacity)

	require.NoError(t, f.charge(t, false))

	f.requireUsed(t, quotaTestCapacity)
}

// TestChargeStorageQuotaFullSyncDuringCharge has the full sync count the volume
// after the charge found no CnsVolumeInfo, but before its patch lands.
func TestChargeStorageQuotaFullSyncDuringCharge(t *testing.T) {
	f := newQuotaFixture(t)
	patches := 0
	f.beforePatch = func() error {
		if patches++; patches == 1 {
			f.fullSync(t, quotaTestVolumeID, quotaTestCapacity)
		}
		return nil
	}

	require.NoError(t, f.charge(t, false))

	require.Equal(t, 1, patches, "after the conflict the volume is already counted, so nothing is patched")
	f.requireUsed(t, quotaTestCapacity)
}

// TestChargeStorageQuotaKeepsConcurrentUsage checks that a conflict with a change
// for another volume is retried and still charges this one.
func TestChargeStorageQuotaKeepsConcurrentUsage(t *testing.T) {
	f := newQuotaFixture(t)
	patches := 0
	f.beforePatch = func() error {
		if patches++; patches == 1 {
			f.fullSync(t, "other-volume", "5Gi")
		}
		return nil
	}

	require.NoError(t, f.charge(t, false))

	f.requireUsed(t, "15Gi")
}

// TestChargeStorageQuotaChargesOnce checks that a retry before the CnsVolumeInfo
// is created does not charge again.
func TestChargeStorageQuotaChargesOnce(t *testing.T) {
	f := newQuotaFixture(t)

	require.NoError(t, f.charge(t, false))
	require.NoError(t, f.charge(t, false))

	f.requireUsed(t, quotaTestCapacity)
}

// TestChargeStorageQuotaLostResponse checks that a charge that was applied but
// reported as failed is not repeated.
func TestChargeStorageQuotaLostResponse(t *testing.T) {
	f := newQuotaFixture(t)
	f.afterPatch = func() error { return errors.New("injected lost response") }
	require.Error(t, f.charge(t, false))
	f.requireUsed(t, quotaTestCapacity)

	f.afterPatch = nil
	require.NoError(t, f.charge(t, false))

	f.requireUsed(t, quotaTestCapacity)
}

// TestChargeStorageQuotaRetriesUnappliedCharge covers the failures after which
// nothing was written, so the retry must charge.
func TestChargeStorageQuotaRetriesUnappliedCharge(t *testing.T) {
	for name, setFailing := range map[string]func(f *quotaFixture, failing bool){
		"marker not recorded": func(f *quotaFixture, failing bool) { f.failMarker = failing },
		"CnsVolumeInfo lookup fails": func(f *quotaFixture, failing bool) {
			f.volumeInfos.getErr = nil
			if failing {
				f.volumeInfos.getErr = errors.New("injected lookup failure")
			}
		},
		"conflict retries exhausted": func(f *quotaFixture, failing bool) {
			f.beforePatch = nil
			if failing {
				f.beforePatch = func() error {
					return apierrors.NewConflict(schema.GroupResource{Resource: "storagepolicyusages"},
						f.spuKey.Name, errors.New("changed"))
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newQuotaFixture(t)
			setFailing(f, true)
			require.Error(t, f.charge(t, false))
			f.requireUsed(t, "0")
			require.False(t, isStorageQuotaCharged(f.crv(t)))

			setFailing(f, false)
			require.NoError(t, f.charge(t, false))
			f.requireUsed(t, quotaTestCapacity)
		})
	}
}

// TestChargeStorageQuotaTerminatingVolumeInfo checks that a restore waits for a
// terminating CnsVolumeInfo without charging, and that an ordinary registration
// leaves the volume to the full sync, which counts terminating ones too.
func TestChargeStorageQuotaTerminatingVolumeInfo(t *testing.T) {
	now := metav1.Now()
	terminating := &cnsvolumeinfov1alpha1.CNSVolumeInfo{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}}

	f := newQuotaFixture(t)
	f.volumeInfos.infos[quotaTestVolumeID] = terminating
	require.ErrorContains(t, f.charge(t, true), "terminating")
	require.False(t, isStorageQuotaCharged(f.crv(t)))
	f.requireUsed(t, "0")
	delete(f.volumeInfos.infos, quotaTestVolumeID)
	require.NoError(t, f.charge(t, true))
	f.requireUsed(t, quotaTestCapacity)

	f = newQuotaFixture(t)
	f.volumeInfos.infos[quotaTestVolumeID] = terminating
	require.NoError(t, f.charge(t, false))
	f.requireUsed(t, "0")
}

// newQuotaReconcileFixture drives the real Reconcile, with quota accounting on,
// until the 1Gi PVC of bindFixture is waiting to bind.
func newQuotaReconcileFixture(t *testing.T) (*bindFixture, *quotaFixture) {
	t.Helper()
	b := newBindFixture(t)
	*b.clearFail = false
	q := &quotaFixture{r: b.r, volumeInfos: &fakeQuotaVolumeInfoService{
		infos: map[string]*cnsvolumeinfov1alpha1.CNSVolumeInfo{}}}
	q.useFakeStoragePolicyUsage(t, b.ns, "test-sc")
	b.r.volumeInfoService = q.volumeInfos
	patches := gomonkey.ApplyFunc(resolveStorageClassNameForRegistration,
		func(context.Context, clientset.Interface, client.Client, *api.CnsRegisterVolume,
			*v1.PersistentVolumeClaim, string, string, bool) (string, error) {
			return "test-sc", nil
		})
	t.Cleanup(patches.Reset)
	oldIsolation := workloadDomainIsolationEnabled
	t.Cleanup(func() { workloadDomainIsolationEnabled = oldIsolation })
	workloadDomainIsolationEnabled = false
	syncer.IsPodVMOnStretchSupervisorFSSEnabled = true // Restored by newBindFixture.
	b.createPVAndPVC(t)
	return b, q
}

// TestReconcileFullSyncBetweenBindAndCharge runs UBMCNS-2973 through Reconcile.
func TestReconcileFullSyncBetweenBindAndCharge(t *testing.T) {
	b, q := newQuotaReconcileFixture(t)
	b.setPVCPhase(t, v1.ClaimBound)
	q.fullSync(t, "dummy-volume-id", "1Gi")

	_, err := reconcileUntilSettled(context.Background(), b.r, b.req)

	require.NoError(t, err)
	require.True(t, b.cr(t).Status.Registered)
	q.requireUsed(t, "1Gi")
}

// TestReconcileChargesBeforeVolumeInfo checks the order that chargeStorageQuota
// depends on, and that a failed CnsVolumeInfo create does not repeat the charge.
func TestReconcileChargesBeforeVolumeInfo(t *testing.T) {
	b, q := newQuotaReconcileFixture(t)
	b.setPVCPhase(t, v1.ClaimBound)
	creates := 0
	q.volumeInfos.onCreate = func() {
		creates++
		q.requireUsed(t, "1Gi")
	}
	q.volumeInfos.createErr = errors.New("injected create failure")
	_, err := b.r.Reconcile(context.Background(), b.req)
	require.NoError(t, err)
	require.Equal(t, 1, creates)
	require.False(t, b.cr(t).Status.Registered)

	q.volumeInfos.createErr = nil
	_, err = reconcileUntilSettled(context.Background(), b.r, b.req)

	require.NoError(t, err)
	require.Equal(t, 2, creates)
	require.True(t, b.cr(t).Status.Registered)
	q.requireUsed(t, "1Gi")
}
