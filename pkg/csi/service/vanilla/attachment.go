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

package vanilla

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/node"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// getVMForUnpublish returns nil, nil only when neither the UUID search nor the saved
// VM reference finds the VM. A failed UUID search alone is not evidence of deletion.
func (c *controller) getVMForUnpublish(ctx context.Context, volumeID, nodeID string,
	vcHost commontypes.FQDN) (*vsphere.VirtualMachine, error) {
	log := logger.GetLogger(ctx).With("volumeID", volumeID, "nodeID", nodeID, "vCenter", vcHost)
	va, err := commonco.ContainerOrchestratorUtility.GetVolumeAttachment(ctx, volumeID, nodeID)
	if err != nil && !apierrors.IsNotFound(err) {
		log.Errorw("Cannot read volume attachment", "error", err)
		return nil, status.Errorf(codes.Unavailable, "cannot read volume attachment: %v", err)
	}
	var metadata map[string]string
	if err == nil && va != nil {
		metadata = va.Status.AttachmentMetadata
	}
	// Neither new key is present on attachments created by older drivers.
	// A partially written identity must not silently use a different VM.
	hasIdentity := metadata[common.AttributeVmMoRef] != "" || metadata[common.AttributeVCenterInstanceUUID] != ""
	if hasIdentity && nodeID != va.Spec.NodeName && !strings.EqualFold(nodeID, metadata[common.AttributeVmUUID]) {
		return nil, status.Error(codes.FailedPrecondition, "attachment VM UUID does not match requested node")
	}
	vm, err := c.nodeMgr.GetNodeVMByNameOrUUID(ctx, nodeID)
	if errors.Is(err, node.ErrNodeNotFound) {
		vm, err = c.nodeMgr.GetNodeVMByUuid(ctx, nodeID)
	}
	if err == nil {
		if vm == nil {
			return nil, status.Error(codes.Unavailable, "VM lookup returned no VM")
		}
		return vm, nil
	}
	if !errors.Is(err, vsphere.ErrVMNotFound) {
		log.Errorw("Cannot look up VM", "error", err)
		return nil, status.Errorf(codes.Unavailable, "cannot look up VM: %v", err)
	}
	if !hasIdentity {
		return nil, nil
	}
	vc, err := getVCenterManagerForVCenter(ctx, c).GetVirtualCenter(ctx, vcHost)
	if err != nil {
		log.Errorw("Cannot get vCenter for saved VM", "error", err)
		return nil, status.Errorf(codes.Unavailable, "cannot get vCenter for saved VM: %v", err)
	}
	if err := vc.Connect(ctx); err != nil {
		log.Errorw("Cannot connect to vCenter for saved VM", "error", err)
		return nil, status.Errorf(codes.Unavailable, "cannot connect to vCenter for saved VM: %v", err)
	}
	return common.GetSavedAttachmentVM(ctx, vc, metadata, false)
}
