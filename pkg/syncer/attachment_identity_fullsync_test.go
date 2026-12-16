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
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/vmware/govmomi"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25"
	"github.com/vmware/govmomi/vim25/methods"
	"github.com/vmware/govmomi/vim25/soap"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

type attachmentIdentityLookupCounter struct {
	soap.RoundTripper
	lookups int
}

func (c *attachmentIdentityLookupCounter) RoundTrip(ctx context.Context, req, res soap.HasFault) error {
	if _, ok := req.(*methods.FindByUuidBody); ok {
		c.lookups++
	}
	return c.RoundTripper.RoundTrip(ctx, req, res)
}

func newAttachmentIdentitySyncer(t *testing.T, flavor cnstypes.CnsClusterFlavor,
	vas ...*storagev1.VolumeAttachment) (*metadataSyncInformer, *fake.Clientset, cache.Indexer) {
	t.Helper()
	objects := make([]runtime.Object, len(vas))
	for i, va := range vas {
		objects[i] = va.DeepCopy()
	}
	client := fake.NewClientset(objects...)
	factory := informers.NewSharedInformerFactory(client, 0)
	manager := k8s.NewInformerFromFactory(context.Background(), client, factory)
	manager.InitVolumeAttachmentInformer()
	indexer := manager.GetVolumeAttachmentInformer().GetIndexer()
	for _, va := range vas {
		if err := indexer.Add(va.DeepCopy()); err != nil {
			logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
			t.FailNow()
		}
	}
	return &metadataSyncInformer{
		clusterFlavor: flavor, k8sInformerManager: manager, vaLister: manager.GetVolumeAttachmentLister(),
	}, client, indexer
}

func TestAttachmentIdentityFullSync(t *testing.T) {
	err := simulator.VPX().Run(func(ctx context.Context, client *vim25.Client) error {
		vms, err := find.NewFinder(client).VirtualMachineList(ctx, "/*/vm/*")
		if err != nil {
			return err
		}
		vm := vms[0]
		simVM := simulator.Map(ctx).Get(vm.Reference()).(*simulator.VirtualMachine)
		vc := &vsphere.VirtualCenter{
			Client: &govmomi.Client{Client: client},
			Config: &vsphere.VirtualCenterConfig{Host: commontypes.NewFQDN("vc.example")},
		}
		counter := &attachmentIdentityLookupCounter{RoundTripper: client.RoundTripper}
		client.RoundTripper = counter
		pvs := []*v1.PersistentVolume{{ObjectMeta: metav1.ObjectMeta{Name: "pv"}}}
		saved := make(map[cnstypes.CnsClusterFlavor]map[string]string)
		for _, flavor := range []cnstypes.CnsClusterFlavor{
			cnstypes.CnsClusterFlavorVanilla, cnstypes.CnsClusterFlavorWorkload,
		} {
			t.Run(string(flavor), func(t *testing.T) {
				vmUUID := simVM.Config.Uuid
				if flavor == cnstypes.CnsClusterFlavorWorkload {
					vmUUID = simVM.Config.InstanceUuid
				}
				base := &storagev1.VolumeAttachment{
					ObjectMeta: metav1.ObjectMeta{Name: "va", UID: "original", ResourceVersion: "7",
						Annotations: map[string]string{"csi.alpha.kubernetes.io/node-id": vmUUID}},
					Spec: storagev1.VolumeAttachmentSpec{Attacher: common.VSphereCSIDriverName, NodeName: "worker",
						Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pvs[0].Name}},
					Status: storagev1.VolumeAttachmentStatus{Attached: true, AttachmentMetadata: map[string]string{
						common.AttributeDiskType: common.DiskTypeBlockVolume, common.AttributeFirstClassDiskUUID: "disk-uuid",
					}},
				}
				if flavor == cnstypes.CnsClusterFlavorWorkload {
					base.Status.AttachmentMetadata[common.AttributeVmUUID] = vmUUID
				}
				t.Run("backfill and repeat", func(t *testing.T) {
					second := base.DeepCopy()
					second.Name = "second"
					ms, kube, indexer := newAttachmentIdentitySyncer(t, flavor, base, second)
					before := counter.lookups
					backfillAttachmentVMIdentities(ctx, ms, vc, pvs)
					if counter.lookups-before != 1 {
						logger.GetLogger(t.Context()).Errorw("Expected one lookup per VM", "test", t.Name(),
							"lookupCount", counter.lookups-before)
						t.FailNow()
					}
					for _, name := range []string{base.Name, second.Name} {
						got, err := kube.StorageV1().VolumeAttachments().Get(ctx, name, metav1.GetOptions{})
						if err != nil {
							logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
							t.FailNow()
						}
						metadata := got.Status.AttachmentMetadata
						if !got.Status.Attached || metadata[common.AttributeFirstClassDiskUUID] != "disk-uuid" ||
							metadata[common.AttributeDiskType] != common.DiskTypeBlockVolume ||
							metadata[common.AttributeVmMoRef] != vm.Reference().Value || metadata[common.AttributeVmUUID] != vmUUID ||
							metadata[common.AttributeVCenterInstanceUUID] != client.ServiceContent.About.InstanceUuid {
							logger.GetLogger(t.Context()).Errorw("Unexpected backfilled status", "test", t.Name(), "status", got.Status)
							t.FailNow()
						}
						saved[flavor] = metadata
						if err := indexer.Update(got); err != nil {
							logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
							t.FailNow()
						}
					}
					kube.ClearActions()
					before = counter.lookups
					backfillAttachmentVMIdentities(ctx, ms, vc, pvs)
					if len(kube.Actions()) != 0 || counter.lookups != before {
						logger.GetLogger(t.Context()).Errorw("completed backfill repeated API operations", "test", t.Name())
						t.FailNow()
					}
				})
				for _, tc := range []struct {
					name   string
					change func(*storagev1.VolumeAttachment)
				}{
					{"other driver", func(va *storagev1.VolumeAttachment) { va.Spec.Attacher = "other" }},
					{"not attached", func(va *storagev1.VolumeAttachment) { va.Status.Attached = false }},
					{"fake attached", func(va *storagev1.VolumeAttachment) {
						va.Status.AttachmentMetadata[common.AttributeFakeAttached] = "true"
					}},
					{"file volume", func(va *storagev1.VolumeAttachment) {
						va.Status.AttachmentMetadata[common.AttributeDiskType] = common.DiskTypeFileVolume
					}},
					{"partial identity", func(va *storagev1.VolumeAttachment) {
						va.Status.AttachmentMetadata[common.AttributeVmMoRef] = "existing-vm"
					}},
					{"PV on another VC", func(va *storagev1.VolumeAttachment) {
						other := "other-pv"
						va.Spec.Source.PersistentVolumeName = &other
					}},
					{"missing UUID", func(va *storagev1.VolumeAttachment) {
						va.Annotations = nil
						delete(va.Status.AttachmentMetadata, common.AttributeVmUUID)
					}},
				} {
					t.Run(tc.name, func(t *testing.T) {
						va := base.DeepCopy()
						tc.change(va)
						ms, kube, _ := newAttachmentIdentitySyncer(t, flavor, va)
						before := counter.lookups
						backfillAttachmentVMIdentities(ctx, ms, vc, pvs)
						if len(kube.Actions()) != 0 || counter.lookups != before {
							logger.GetLogger(t.Context()).Errorw("ineligible attachment triggered API operations", "test", t.Name())
							t.FailNow()
						}
					})
				}
				t.Run("inaccessible then recovered", func(t *testing.T) {
					ms, kube, _ := newAttachmentIdentitySyncer(t, flavor, base)
					originalState := simVM.Runtime.ConnectionState
					defer func() { simVM.Runtime.ConnectionState = originalState }()
					simVM.Runtime.ConnectionState = vimtypes.VirtualMachineConnectionStateInaccessible
					backfillAttachmentVMIdentities(ctx, ms, vc, pvs)
					if len(kube.Actions()) != 0 {
						logger.GetLogger(t.Context()).Errorw("backfilled an inaccessible VM", "test", t.Name())
						t.FailNow()
					}
					simVM.Runtime.ConnectionState = originalState
					backfillAttachmentVMIdentities(ctx, ms, vc, pvs)
					if len(kube.Actions()) != 1 || kube.Actions()[0].GetVerb() != "patch" {
						logger.GetLogger(t.Context()).Errorw("next pass did not retry recovered VM", "test", t.Name())
						t.FailNow()
					}
				})
				t.Run("missing VM does not stop other attachments", func(t *testing.T) {
					missing := base.DeepCopy()
					missing.Name = "missing-vm"
					missingUUID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
					missing.Annotations["csi.alpha.kubernetes.io/node-id"] = missingUUID
					if flavor == cnstypes.CnsClusterFlavorWorkload {
						missing.Status.AttachmentMetadata[common.AttributeVmUUID] = missingUUID
					}
					ms, kube, _ := newAttachmentIdentitySyncer(t, flavor, base, missing)
					backfillAttachmentVMIdentities(ctx, ms, vc, pvs)
					if len(kube.Actions()) != 1 || kube.Actions()[0].(clienttesting.PatchAction).GetName() != base.Name {
						logger.GetLogger(t.Context()).Errorw("Expected only the healthy VM to be backfilled", "test", t.Name(),
							"actions", kube.Actions())
						t.FailNow()
					}
				})
				t.Run("cancelled pass", func(t *testing.T) {
					ms, kube, _ := newAttachmentIdentitySyncer(t, flavor, base)
					cancelled, cancel := context.WithCancel(ctx)
					cancel()
					before := counter.lookups
					backfillAttachmentVMIdentities(cancelled, ms, vc, pvs)
					if len(kube.Actions()) != 0 || counter.lookups != before {
						logger.GetLogger(t.Context()).Errorw("cancelled backfill continued processing attachments", "test", t.Name())
						t.FailNow()
					}
				})
				t.Run("conflict does not stop other attachments", func(t *testing.T) {
					second := base.DeepCopy()
					second.Name = "second"
					ms, kube, _ := newAttachmentIdentitySyncer(t, flavor, base, second)
					conflict := true
					kube.PrependReactor("patch", "volumeattachments", func(action clienttesting.Action) (bool, runtime.Object, error) {
						patchAction := action.(clienttesting.PatchAction)
						var patch storagev1.VolumeAttachment
						if err := json.Unmarshal(patchAction.GetPatch(), &patch); err != nil {
							logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
							t.FailNow()
						}
						if patch.UID != base.UID || patch.ResourceVersion != base.ResourceVersion || action.GetSubresource() != "status" {
							logger.GetLogger(t.Context()).Errorw("Missing status patch preconditions", "test", t.Name(),
								"patch", patch)
							t.FailNow()
						}
						if conflict && patchAction.GetName() == base.Name {
							return true, nil, apierrors.NewConflict(storagev1.Resource("volumeattachments"),
								base.Name, errors.New("changed"))
						}
						return false, nil, nil
					})
					backfillAttachmentVMIdentities(ctx, ms, vc, pvs)
					got, _ := kube.StorageV1().VolumeAttachments().Get(ctx, base.Name, metav1.GetOptions{})
					if !reflect.DeepEqual(got.Status, base.Status) {
						logger.GetLogger(t.Context()).Errorw("conflicting attachment was modified", "test", t.Name())
						t.FailNow()
					}
					got, _ = kube.StorageV1().VolumeAttachments().Get(ctx, second.Name, metav1.GetOptions{})
					if got.Status.AttachmentMetadata[common.AttributeVmMoRef] == "" {
						logger.GetLogger(t.Context()).Errorw("Conflict prevented another attachment from being backfilled",
							"test", t.Name())
						t.FailNow()
					}
					conflict = false
					backfillAttachmentVMIdentities(ctx, ms, vc, pvs)
					got, _ = kube.StorageV1().VolumeAttachments().Get(ctx, base.Name, metav1.GetOptions{})
					if got.Status.AttachmentMetadata[common.AttributeVmMoRef] == "" {
						logger.GetLogger(t.Context()).Errorw("next pass did not retry failed patch", "test", t.Name())
						t.FailNow()
					}
				})
			})
		}
		// The backfilled identity must enable the original deleted-VM cleanup,
		// even after UUID search can no longer find the VM.
		simulator.Map(ctx).Remove(simulator.NewContext(), vm.Reference())
		for flavor, identity := range saved {
			instanceUUID := flavor == cnstypes.CnsClusterFlavorWorkload
			found, err := common.GetSavedAttachmentVM(ctx, vc, identity, instanceUUID)
			if err != nil || found != nil {
				logger.GetLogger(t.Context()).Errorw("Backfilled attachment cannot verify deleted VM", "test", t.Name(),
					"clusterFlavor", flavor, "vm", found, "error", err)
				t.FailNow()
			}
		}
		return nil
	})
	if err != nil {
		logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
		t.FailNow()
	}
}
