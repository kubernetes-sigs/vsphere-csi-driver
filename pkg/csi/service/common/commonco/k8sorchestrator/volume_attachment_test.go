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
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	cnstypes "github.com/vmware/govmomi/cns/types"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

func TestAttachmentLookupByNodeID(t *testing.T) {
	for _, volumeID := range []string{"cns-volume-id", "[datastore] folder/disk.vmdk"} {
		t.Run(volumeID, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			nodeName, nodeID := "worker-1", "vm-uuid"
			digest := sha256.Sum256([]byte(volumeID + common.VSphereCSIDriverName + nodeName))
			va := &storagev1.VolumeAttachment{
				ObjectMeta: metav1.ObjectMeta{
					Name: "csi-" + hex.EncodeToString(digest[:]),
					UID:  "original", Annotations: map[string]string{attachmentNodeIDAnnotation: nodeID},
				},
				Spec: storagev1.VolumeAttachmentSpec{Attacher: common.VSphereCSIDriverName, NodeName: nodeName},
				Status: storagev1.VolumeAttachmentStatus{AttachmentMetadata: map[string]string{
					common.AttributeVmMoRef: "vm-123",
				}},
			}
			// No Node or CSINode exists. Simulates a restart after Node deletion.
			client := fake.NewClientset(va)
			factory := informers.NewSharedInformerFactory(client, 0)
			manager := k8s.NewInformerFromFactory(ctx, client, factory)
			manager.InitVolumeAttachmentInformer()
			informer := manager.GetVolumeAttachmentInformer()
			if err := informer.AddIndexers(cache.Indexers{attachmentNodeIndex: attachmentNodeIndexFunc}); err != nil {
				logger.GetLogger(t.Context()).Errorw("Test operation failed", "test", t.Name(), "error", err)
				t.FailNow()
			}
			co := &K8sOrchestrator{
				k8sClient: client, informerManager: manager, clusterFlavor: cnstypes.CnsClusterFlavorVanilla,
			}
			if _, err := co.GetVolumeAttachment(ctx, volumeID, nodeID); err == nil {
				logger.GetLogger(t.Context()).Errorw("unsynced cache must not supply an attachment", "test", t.Name())
				t.FailNow()
			}
			factory.Start(ctx.Done())
			if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
				logger.GetLogger(t.Context()).Errorw("cache failed to sync", "test", t.Name())
				t.FailNow()
			}
			client.ClearActions()
			for _, id := range []string{nodeID, nodeName} {
				found, err := co.GetVolumeAttachment(ctx, volumeID, id)
				if err != nil || found.UID != va.UID || found.Status.AttachmentMetadata[common.AttributeVmMoRef] != "vm-123" {
					logger.GetLogger(t.Context()).Errorw("Unexpected attachment lookup result", "test", t.Name(),
						"nodeID", id, "attachment", found, "error", err)
					t.FailNow()
				}
			}
			if _, err := co.GetVolumeAttachment(ctx, "other-volume", nodeID); !apierrors.IsNotFound(err) {
				logger.GetLogger(t.Context()).Errorw("Expected missing volume", "test", t.Name(), "error", err)
				t.FailNow()
			}
			if _, err := co.GetVolumeAttachment(ctx, volumeID, "other-node"); !apierrors.IsNotFound(err) {
				logger.GetLogger(t.Context()).Errorw("Expected missing node", "test", t.Name(), "error", err)
				t.FailNow()
			}
			for _, action := range client.Actions() {
				if action.GetVerb() != "get" || action.GetResource().Resource != "volumeattachments" {
					logger.GetLogger(t.Context()).Errorw("Lookup must use index and targeted GET", "test", t.Name(),
						"action", action)
					t.FailNow()
				}
			}
			// The informer still has the old attachment, but an authoritative
			// GET observes its replacement. Never use the stale incarnation.
			client.PrependReactor("get", "volumeattachments", func(clienttesting.Action) (bool, runtime.Object, error) {
				replacement := va.DeepCopy()
				replacement.UID = "replacement"
				return true, replacement, nil
			})
			if _, err := co.GetVolumeAttachment(ctx, volumeID, nodeID); err == nil {
				logger.GetLogger(t.Context()).Errorw("accepted a different attachment incarnation", "test", t.Name())
				t.FailNow()
			}
		})
	}
}

func TestAttachmentNodeIndex(t *testing.T) {
	va := &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{attachmentNodeIDAnnotation: "uuid"}},
		Spec:       storagev1.VolumeAttachmentSpec{Attacher: "another-driver", NodeName: "worker"},
	}
	keys, err := attachmentNodeIndexFunc(va)
	if err != nil || len(keys) != 0 {
		logger.GetLogger(t.Context()).Errorw("Indexed a different driver", "test", t.Name(), "keys", keys, "error", err)
		t.FailNow()
	}
	va.Spec.Attacher = common.VSphereCSIDriverName
	keys, err = attachmentNodeIndexFunc(va)
	if err != nil || len(keys) != 2 || keys[0] != "name/worker" || keys[1] != "id/uuid" {
		logger.GetLogger(t.Context()).Errorw("Unexpected index keys", "test", t.Name(), "keys", keys, "error", err)
		t.FailNow()
	}
}
