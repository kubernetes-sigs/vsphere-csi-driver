/*
Copyright 2019 The Kubernetes Authors.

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

package wcpguest

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/container-storage-interface/spec/lib/go/csi"
	snap "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	csifault "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fault"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
)

const (
	// Default timeout for provision, used unless overridden by user in
	// csi-controller YAML.
	defaultProvisionTimeoutInMin = 4

	// Timeout for attach and detach operation for watching on VirtualMachines
	// instances, used unless overridden by user in csi-controller YAML.
	defaultAttacherTimeoutInMin = 4

	// Default timeout for resize, used unless overridden by user in
	// csi-controller YAML.
	defaultResizeTimeoutInMin = 4

	// Default timeout for create snapshot, used unless overridden by user in
	// csi-controller YAML.
	defaultSnapshotTimeoutInMin = 4

	// Default timeout for ModifyVolume, used unless overridden by user in
	// csi-controller YAML.
	defaultModifyVolumeTimeoutInMin = 4
)

// validateGuestClusterCreateVolumeRequest is the helper function to validate
// CreateVolumeRequest for Guest Cluster CSI driver.
// Function returns error if validation fails otherwise returns nil.
func validateGuestClusterCreateVolumeRequest(ctx context.Context, req *csi.CreateVolumeRequest) error {
	log := logger.GetLogger(ctx)
	// Validate Name length of volumeName is > 4, eg: pvc-xxxxx
	if len(req.Name) <= 4 {
		return logger.LogNewErrorCodef(log, codes.InvalidArgument, "Volume name %s is not valid", req.Name)
	}
	tkgsHAEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA)
	// Get create params
	for param, val := range req.GetParameters() {
		switch strings.ToLower(param) {
		case common.AttributeSupervisorStorageClass:
			// Validate if the req contains non-empty common.AttributeSupervisorStorageClass
			if val == "" {
				return logger.LogNewErrorCodef(log, codes.InvalidArgument,
					"volume parameter %s is not set in the CreateVolume request",
					common.AttributeSupervisorStorageClass)
			}
		case common.AttributeStorageTopologyType:
			if tkgsHAEnabled {
				storageTopologyTypeVal := strings.ToLower(val)
				if storageTopologyTypeVal != "" && storageTopologyTypeVal != "zonal" {
					return logger.LogNewErrorCodef(log, codes.InvalidArgument,
						"invalid value %q received for %q parameter.", val, param)
				}
			} else {
				return logger.LogNewErrorCodef(log, codes.InvalidArgument,
					"Volume parameter %s is not a valid GC CSI parameter", param)
			}
		case common.AttributePvcNamespace:
		case common.AttributePvcName:
		case common.AttributePvName:
		case common.AttributeStorageClassName:
			log.Debugf("Attribute: %s, Value: %s", param, val)
		default:
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"Volume parameter %s is not a valid GC CSI parameter", param)
		}
	}

	// Fail file volume creation if file volume feature gate is disabled
	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.FileVolume) &&
		common.IsFileVolumeRequest(ctx, req.GetVolumeCapabilities()) {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "File volume provisioning is not supported.")
	}
	return common.ValidateCreateVolumeRequest(ctx, req)
}

// validateGuestClusterDeleteVolumeRequest is the helper function to validate
// DeleteVolumeRequest for pvCSI driver.
// Function returns error if validation fails otherwise returns nil.
func validateGuestClusterDeleteVolumeRequest(ctx context.Context, req *csi.DeleteVolumeRequest) error {
	return common.ValidateDeleteVolumeRequest(ctx, req)
}

// validateGuestClusterControllerPublishVolumeRequest is the helper function to validate
// pvcsi ControllerPublishVolumeRequest. Function returns error if validation fails otherwise returns nil.
func validateGuestClusterControllerPublishVolumeRequest(ctx context.Context,
	req *csi.ControllerPublishVolumeRequest) error {
	return common.ValidateControllerPublishVolumeRequest(ctx, req)
}

// validateGuestClusterControllerUnpublishVolumeRequest is the helper function to validate
// pvcsi ControllerUnpublishVolumeRequest. Function returns error if validation fails otherwise returns nil.
func validateGuestClusterControllerUnpublishVolumeRequest(ctx context.Context,
	req *csi.ControllerUnpublishVolumeRequest) error {
	return common.ValidateControllerUnpublishVolumeRequest(ctx, req)
}

func validateGuestClusterControllerExpandVolumeRequest(ctx context.Context,
	req *csi.ControllerExpandVolumeRequest) error {
	return common.ValidateControllerExpandVolumeRequest(ctx, req)
}

// checkForSupervisorPVCCondition returns nil if the PVC condition is set as
// required in the supervisor cluster before timeout, otherwise returns error.
func checkForSupervisorPVCCondition(ctx context.Context, client clientset.Interface,
	claim *v1.PersistentVolumeClaim, reqCondition v1.PersistentVolumeClaimConditionType,
	reqSize *resource.Quantity, timeout time.Duration) error {
	log := logger.GetLogger(ctx)
	pvcName := claim.Name
	ns := claim.Namespace
	timeoutSeconds := int64(timeout.Seconds())

	log.Infof("Waiting up to %d seconds for supervisor PersistentVolumeClaim %s in namespace %s to have %s condition "+
		"and %s size", timeoutSeconds, pvcName, ns, reqCondition, reqSize.String())
	watchClaim, err := client.CoreV1().PersistentVolumeClaims(ns).Watch(
		ctx,
		metav1.ListOptions{
			FieldSelector:  fields.OneTermEqualSelector("metadata.name", pvcName).String(),
			TimeoutSeconds: &timeoutSeconds,
			Watch:          true,
		})
	if err != nil {
		errMsg := fmt.Errorf("failed to watch supervisor PersistentVolumeClaim %s in namespace %s with Error: %+v",
			pvcName, ns, err)
		log.Error(errMsg)
		return errMsg
	}
	defer watchClaim.Stop()

	for event := range watchClaim.ResultChan() {
		pvc, ok := event.Object.(*v1.PersistentVolumeClaim)
		if !ok {
			continue
		}
		if checkPVCCondition(ctx, pvc, reqCondition, reqSize) {
			return nil
		}
	}
	return fmt.Errorf("supervisor PersistentVolumeClaim %s in namespace %s not in %s condition and %s size "+
		"within %d seconds", pvcName, ns, reqCondition, reqSize.String(), timeoutSeconds)
}

// checkPVCCondition returns true if the PVC condition is set as required (FileSystemResizePending) in
// the supervisor cluster, otherwise returns false. It checks PVC request size along with the condition
// to make sure that we are checking condition on the correct PVC instance when multiple resize requests
// are made on the same PVC in quick succession.
func checkPVCCondition(ctx context.Context, pvc *v1.PersistentVolumeClaim,
	reqCondition v1.PersistentVolumeClaimConditionType, reqSize *resource.Quantity) bool {
	log := logger.GetLogger(ctx)
	for _, condition := range pvc.Status.Conditions {
		log.Debugf("PersistentVolumeClaim %s in namespace %s is in %s condition", pvc.Name,
			pvc.Namespace, condition.Type)
		if condition.Type == reqCondition {
			pvcSize := pvc.Spec.Resources.Requests[v1.ResourceName(v1.ResourceStorage)]
			if pvcSize.Value() == reqSize.Value() {
				log.Infof("PersistentVolumeClaim %s in namespace %s is in %s condition and "+
					"its request size is %s", pvc.Name, pvc.Namespace, condition.Type, reqSize.String())
				return true
			} else {
				log.Infof("PersistentVolumeClaim %s in namespace %s is in %s condition, its "+
					"desired request size is %s, but current request size is %s", pvc.Name, pvc.Namespace,
					condition.Type, reqSize.String(), pvcSize.String())
				return false
			}
		}
	}
	return false
}

// getAccessMode returns the PersistentVolumeAccessMode for the PVC Spec given VolumeCapability_AccessMode
func getAccessMode(accessMode csi.VolumeCapability_AccessMode_Mode) v1.PersistentVolumeAccessMode {
	switch accessMode {
	case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER:
		return v1.ReadWriteOnce
	case csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER:
		return v1.ReadWriteMany
	case csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY:
		return v1.ReadOnlyMany
	default:
		return v1.ReadWriteOnce
	}
}

// getPersistentVolumeClaimSpecWithStorageClass return the PersistentVolumeClaim spec with specified storage class
func getPersistentVolumeClaimSpecWithStorageClass(pvcName string, namespace string, diskSize string,
	storageClassName string, pvcAccessMode v1.PersistentVolumeAccessMode, annotations map[string]string,
	labels map[string]string, finalizers []string, volumeSnapshotName string,
	isLinkedCloneRequest bool) *v1.PersistentVolumeClaim {
	claim := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        pvcName,
			Namespace:   namespace,
			Annotations: annotations,
			Labels:      labels,
			Finalizers:  finalizers,
		},
		Spec: v1.PersistentVolumeClaimSpec{
			AccessModes: []v1.PersistentVolumeAccessMode{
				pvcAccessMode,
			},
			Resources: v1.VolumeResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceName(v1.ResourceStorage): resource.MustParse(diskSize),
				},
			},
			StorageClassName: &storageClassName,
		},
	}
	snapshotApiGroup := common.VolumeSnapshotApiGroup
	volumeSnapshotKind := common.VolumeSnapshotKind
	if volumeSnapshotName != "" {
		localObjectReference := &v1.TypedLocalObjectReference{
			APIGroup: &snapshotApiGroup,
			Kind:     volumeSnapshotKind,
			Name:     volumeSnapshotName,
		}
		claim.Spec.DataSource = localObjectReference
	}

	if isLinkedCloneRequest {
		claim.Annotations[common.AttributeIsLinkedClone] = "true"
	}
	return claim
}

func constructVolumeSnapshotWithVolumeSnapshotClass(volumeSnapshotName string, namespace string,
	volumeSnapshotClassName string, pvcName string, annotation map[string]string,
	labels map[string]string, finalizers []string) *snap.VolumeSnapshot {
	volumeSnapshot := &snap.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        volumeSnapshotName,
			Namespace:   namespace,
			Labels:      labels,
			Annotations: annotation,
			Finalizers:  finalizers,
		},
		Spec: snap.VolumeSnapshotSpec{
			Source: snap.VolumeSnapshotSource{
				PersistentVolumeClaimName: &pvcName,
			},
			VolumeSnapshotClassName: &volumeSnapshotClassName,
		},
		Status: nil,
	}
	return volumeSnapshot
}

// translateTopologyHostKey returns a copy of segments with fromKey renamed to
// toKey. If keepHostKey is false, fromKey is dropped instead of renamed
// (used when the host-local FSS/capability is disabled, so a host-scoped
// key is never forwarded across the guest/supervisor boundary where the
// other side wouldn't recognize it, or would misinterpret its value).
// Segments without fromKey are returned unchanged.
func translateTopologyHostKey(segments map[string]string, fromKey, toKey string,
	keepHostKey bool) map[string]string {
	val, ok := segments[fromKey]
	if !ok {
		return segments
	}
	translated := make(map[string]string, len(segments))
	for k, v := range segments {
		if k != fromKey {
			translated[k] = v
		}
	}
	if keepHostKey {
		translated[toKey] = val
	}
	return translated
}

// getWorkerNodeHostValues lists guest cluster Nodes and returns the set of
// distinct common.GuestClusterTopologyLabelHost values observed on worker
// nodes (i.e. nodes without common.ControlPlaneNodeRoleLabel). Host values
// that only ever appear on control plane nodes are absent from the result.
// The returned workerNodeCount is the total number of worker nodes seen,
// regardless of whether they carry the host label.
func getWorkerNodeHostValues(ctx context.Context, guestClient clientset.Interface) (
	workerHostValues map[string]bool, workerNodeCount int, err error) {
	nodeList, err := guestClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("failed to list nodes in guest cluster: %v", err)
	}
	workerHostValues = make(map[string]bool)
	for _, node := range nodeList.Items {
		if _, isControlPlane := node.Labels[common.ControlPlaneNodeRoleLabel]; isControlPlane {
			continue
		}
		workerNodeCount++
		if val, ok := node.Labels[common.GuestClusterTopologyLabelHost]; ok && val != "" {
			workerHostValues[strings.ToLower(val)] = true
		}
	}
	return workerHostValues, workerNodeCount, nil
}

// filterOutControlPlaneOnlyTopologySegments drops any topology segment that
// is pinned to a host where only control plane VMs are deployed. Workload
// pods are never scheduled onto control plane nodes, so a volume provisioned
// against a host with no worker node present can never actually be attached
// to the pod that requested it. Segments without the host key (plain
// zone-scoped topology) are left untouched; the caller is expected to only
// invoke this for host-scoped requests, gated on the host-local-storage-
// support FSS/capability being enabled.
//
// If the guest cluster currently has zero worker nodes, host-local topology
// aware provisioning cannot succeed at all (every segment would be dropped,
// including any that a caller might otherwise expect to survive), so this
// returns an error instead of silently emptying the result.
func filterOutControlPlaneOnlyTopologySegments(ctx context.Context, guestClient clientset.Interface,
	segments []*csi.Topology) ([]*csi.Topology, error) {
	log := logger.GetLogger(ctx)
	if len(segments) == 0 || guestClient == nil {
		return segments, nil
	}
	hasHostKeySegment := false
	for _, topology := range segments {
		if host, ok := topology.Segments[common.GuestClusterTopologyLabelHost]; ok && host != "" {
			hasHostKeySegment = true
			break
		}
	}
	if !hasHostKeySegment {
		// Plain zone-scoped topology request: no host-local requirement to
		// evaluate, so behave exactly as before this filtering existed.
		return segments, nil
	}

	workerHostValues, workerNodeCount, err := getWorkerNodeHostValues(ctx, guestClient)
	if err != nil {
		return nil, err
	}
	if workerNodeCount == 0 {
		return nil, fmt.Errorf("unable to provision a topology aware volume: no worker nodes found in guest cluster")
	}

	filtered := make([]*csi.Topology, 0, len(segments))
	for _, topology := range segments {
		host, hasHostKey := topology.Segments[common.GuestClusterTopologyLabelHost]
		if hasHostKey && host != "" && !workerHostValues[strings.ToLower(host)] {
			log.Infof("filterOutControlPlaneOnlyTopologySegments: dropping topology segment %+v because "+
				"host %q has no worker nodes (control plane VMs only)", topology.Segments, host)
			continue
		}
		filtered = append(filtered, topology)
	}
	return filtered, nil
}

// generateGuestClusterRequestedTopologyJSON translates the topology into a json string to be set on the supervisor
// PVC
func generateGuestClusterRequestedTopologyJSON(topologies []*csi.Topology) (string, error) {
	segmentsArray := make([]string, 0)
	for _, topology := range topologies {
		jsonSegment, err := json.Marshal(topology.Segments)
		if err != nil {
			return "", fmt.Errorf("failed to marshal topology segment: %v to json. Err: %v", topology.Segments, err)
		}
		segmentsArray = append(segmentsArray, string(jsonSegment))
	}
	return "[" + strings.Join(segmentsArray, ",") + "]", nil
}

// validateGuestClusterRequestedTopologyAnnotation validates a DevOps-supplied
// csi.vsphere.volume-requested-topology annotation value on a guest-cluster
// PVC and returns its canonical (whitespace-normalized) JSON representation
// to set on the supervisor PVC.
//
// The accepted shape is the same JSON segment-map array used end-to-end with
// the supervisor, e.g.:
//
//	[{"topology.kubernetes.io/zone":"zone-1"},{"topology.kubernetes.io/zone":"zone-2"}]
//
// The helper rejects empty input, malformed JSON, an empty array, empty inner
// maps, and entries with empty keys or values. It does not enforce a specific
// topology key; the supervisor's existing validation/reconciliation is the
// source of truth on accepted keys.
func validateGuestClusterRequestedTopologyAnnotation(value string) (string, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return "", fmt.Errorf("annotation value is empty")
	}
	segments := make([]map[string]string, 0)
	if err := json.Unmarshal([]byte(trimmed), &segments); err != nil {
		return "", fmt.Errorf("failed to parse annotation value %q as JSON array of "+
			"topology segment maps: %v", trimmed, err)
	}
	if len(segments) == 0 {
		return "", fmt.Errorf("annotation value %q must contain at least one topology segment", trimmed)
	}
	for i, seg := range segments {
		if len(seg) == 0 {
			return "", fmt.Errorf("annotation value %q contains an empty topology segment at index %d",
				trimmed, i)
		}
		for k, v := range seg {
			if strings.TrimSpace(k) == "" {
				return "", fmt.Errorf("annotation value %q contains an empty topology key at index %d",
					trimmed, i)
			}
			if strings.TrimSpace(v) == "" {
				return "", fmt.Errorf("annotation value %q contains an empty topology value for key %q "+
					"at index %d", trimmed, k, i)
			}
		}
	}
	normalized, err := json.Marshal(segments)
	if err != nil {
		return "", fmt.Errorf("failed to marshal normalized topology segments: %v", err)
	}
	return string(normalized), nil
}

// generateVolumeAccessibleTopologyFromPVCAnnotation returns accessible topologies generated using
// PVC annotation "csi.vsphere.volume-accessible-topology".
//
// A Supervisor PVC with the cns.vmware.com/esxi-host-moid annotation was provisioned with
// HostLocalStorage + PodVM v2; its topology is built from the zone plus that host MoID
// (common.GuestAccessibleTopology). Every other PVC, including HostLocalStorage volumes,
// returns the annotation as is.
func generateVolumeAccessibleTopologyFromPVCAnnotation(claim *v1.PersistentVolumeClaim) (
	[]map[string]string, error) {
	if claim.Annotations[common.AttributeESXiHostMoID] != "" {
		return common.GuestAccessibleTopology(claim)
	}
	volumeAccessibleTopology := claim.Annotations[common.AnnVolumeAccessibleTopology]
	if volumeAccessibleTopology == "" {
		return nil, fmt.Errorf("annotation %q is not set for the claim: %q, namespace: %q",
			common.AnnVolumeAccessibleTopology, claim.Name, claim.Namespace)
	}
	volumeAccessibleTopologyArray := make([]map[string]string, 0)
	err := json.Unmarshal([]byte(volumeAccessibleTopology), &volumeAccessibleTopologyArray)
	if err != nil {
		return nil, fmt.Errorf("failed to parse annotation: %q value %v from the claim: %q, namespace: %q. "+
			"err: %v", common.AnnVolumeAccessibleTopology, volumeAccessibleTopology,
			claim.Name, claim.Namespace, err)
	}
	return volumeAccessibleTopologyArray, nil
}

// isPVCInSupervisorClusterBound waits until the PVC reaches the Bound phase in
// the supervisor cluster or the timeout elapses. On success it returns the
// bound PVC object.
func isPVCInSupervisorClusterBound(ctx context.Context, client clientset.Interface,
	claim *v1.PersistentVolumeClaim, timeout time.Duration) (bool, *v1.PersistentVolumeClaim, error) {
	log := logger.GetLogger(ctx)
	pvcName := claim.Name
	ns := claim.Namespace
	timeoutSeconds := int64(timeout.Seconds())

	log.Infof("Waiting up to %d seconds for PersistentVolumeClaim %v in namespace %s to have phase %s",
		timeoutSeconds, pvcName, ns, v1.ClaimBound)
	watchClaim, err := client.CoreV1().PersistentVolumeClaims(ns).Watch(
		ctx,
		metav1.ListOptions{
			FieldSelector:  fields.OneTermEqualSelector("metadata.name", pvcName).String(),
			TimeoutSeconds: &timeoutSeconds,
			Watch:          true,
		})
	if err != nil {
		errMsg := fmt.Errorf("failed to watch PersistentVolumeClaim %s with Error: %v", pvcName, err)
		log.Error(errMsg)
		return false, nil, errMsg
	}
	defer watchClaim.Stop()

	for event := range watchClaim.ResultChan() {
		pvc, ok := event.Object.(*v1.PersistentVolumeClaim)
		if !ok {
			continue
		}
		log.Debugf("PersistentVolumeClaim %s in namespace %s is in state %s. Received event %v",
			pvcName, ns, pvc.Status.Phase, event)
		if pvc.Status.Phase == v1.ClaimBound && pvc.Name == pvcName {
			log.Infof("PersistentVolumeClaim %s in namespace %s is in state %s", pvcName, ns, pvc.Status.Phase)
			return true, pvc, nil
		}
	}
	return false, nil, fmt.Errorf("persistentVolumeClaim %s in namespace %s not in phase %s within %d seconds",
		pvcName, ns, v1.ClaimBound, timeoutSeconds)
}

// patchSupervisorPVCAnnotation patches the supervisor PVC annotation with the given key and value
func patchSupervisorPVCAnnotation(ctx context.Context, client clientset.Interface,
	annotations map[string]string, supervisorPVCName string, supervisorNamespace string) error {
	log := logger.GetLogger(ctx)
	updatedJSON, jsonErr := json.Marshal(annotations)
	if jsonErr != nil {
		return fmt.Errorf("failed to marshal updated annotation for PVC error: %v", jsonErr)
	}

	escapedKey := strings.ReplaceAll(common.AnnKeyGuestClusterPvc, "/", "~1")
	patchPath := "/metadata/annotations/" + escapedKey
	patchPayload := []map[string]interface{}{
		{
			"op":    "add", // "add" works for both inserting and updating keys in a map
			"path":  patchPath,
			"value": string(updatedJSON),
		},
	}

	patchBytes, jsonErr := json.Marshal(patchPayload)
	if jsonErr != nil {
		return fmt.Errorf("failed to marshal updated annotation for PVC error: %v", jsonErr)
	}

	_, patchErr := client.CoreV1().PersistentVolumeClaims(
		supervisorNamespace).Patch(ctx, supervisorPVCName,
		types.JSONPatchType, patchBytes, metav1.PatchOptions{})
	if patchErr != nil {
		return fmt.Errorf("failed to patch guest-cluster annotation on supervisor PVC %s/%s: %v",
			supervisorNamespace, supervisorPVCName, patchErr)
	}
	log.Infof("Successfully patched guest-cluster annotation on supervisor PVC %s/%s with patch %s",
		supervisorNamespace, supervisorPVCName)
	return nil
}

// isStorageQuotaWebhookDenial returns true if err is a Forbidden error returned by the
// supervisor storage quota admission webhooks (validate-quota-on-create.k8s.io /
// validate-quota-on-update.k8s.io), i.e. the request was rejected due to storage quota.
func isStorageQuotaWebhookDenial(err error) bool {
	if err == nil || !apierrors.IsForbidden(err) {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "validate-quota-on-") && strings.Contains(msg, "denied the request")
}

// storageQuotaDeniedError builds a user facing error for a request rejected by the supervisor
// storage quota admission webhook. The webhook also rejects requests for reasons other than
// insufficient quota (e.g. StorageClass not associated with the namespace, missing StorageClass,
// StoragePolicyReservation validation failure), so ResourceExhausted is returned only when the
// rejection is due to insufficient quota and FailedPrecondition is returned otherwise.
func storageQuotaDeniedError(operation, object, supervisorNamespace, storageClass, size string,
	err error) error {
	// The original webhook error is logged by the caller and is not included here to keep the
	// message short, except for the webhook's reason when it is not insufficient quota.
	if strings.Contains(strings.ToLower(err.Error()), "insufficient storage quota") {
		return status.Errorf(codes.ResourceExhausted, "%s for %q (StorageClass: %q, "+
			"requested size: %s) was rejected due to insufficient storage quota in vSphere Namespace %q. "+
			"Please contact the vSphere administrator to increase the storage quota.",
			operation, object, storageClass, size, supervisorNamespace)
	}
	reason := err.Error()
	if _, after, found := strings.Cut(reason, "denied the request: "); found {
		reason = after
	}
	return status.Errorf(codes.FailedPrecondition, "%s for %q (StorageClass: %q, "+
		"requested size: %s) was rejected by the storage quota validation in vSphere Namespace %q. "+
		"Reason: %s", operation, object, storageClass, size, supervisorNamespace, reason)
}

// storageQuotaDeniedAnnotation returns the short, user facing AnnKeyProvisioningError annotation
// value for a request rejected by the supervisor storage quota admission webhook. The descriptive
// message for support is returned by storageQuotaDeniedError.
func storageQuotaDeniedAnnotation(err error) string {
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "insufficient storage quota"):
		return "InsufficientQuota: The storage quota for this cluster's vSphere Namespace is exhausted. " +
			"Contact the vSphere administrator to increase the quota."
	case strings.Contains(msg, "is not associated with"):
		return "StorageClassNotAssociated: This StorageClass is not assigned to this cluster's vSphere " +
			"Namespace. Contact the vSphere administrator to assign it, or use a different StorageClass."
	default:
		return "QuotaValidationFailed: The storage quota validation rejected this request. Contact the " +
			"vSphere administrator and include this PVC's name and namespace."
	}
}

// setGuestPVCProvisioningError sets the AnnKeyProvisioningError annotation with the given
// message on the guest cluster PVC. Errors are only logged as this is best effort.
func setGuestPVCProvisioningError(ctx context.Context, guestClient clientset.Interface,
	pvcNamespace, pvcName, message string) {
	patchGuestPVCProvisioningError(ctx, guestClient, pvcNamespace, pvcName, &message)
}

// clearGuestPVCProvisioningError removes the AnnKeyProvisioningError annotation from the guest
// cluster PVC, if present. Errors are only logged as this is best effort.
func clearGuestPVCProvisioningError(ctx context.Context, guestClient clientset.Interface,
	pvcNamespace, pvcName string) {
	patchGuestPVCProvisioningError(ctx, guestClient, pvcNamespace, pvcName, nil)
}

// guestPVCFromSupervisorPVC returns the guest cluster PVC namespace and name recorded in the
// AnnKeyGuestClusterPvc annotation of the supervisor PVC, or empty strings if not available.
func guestPVCFromSupervisorPVC(svPVC *v1.PersistentVolumeClaim) (string, string) {
	var guestPvcAnnot map[string]string
	if err := json.Unmarshal([]byte(svPVC.Annotations[common.AnnKeyGuestClusterPvc]), &guestPvcAnnot); err != nil {
		return "", ""
	}
	return guestPvcAnnot[common.GuestClusterAnnotKeyNamespace], guestPvcAnnot[common.GuestClusterAnnotKeyName]
}

// expansionQuotaDenied returns the error for a supervisor PVC expansion rejected by the storage
// quota webhook and records it on the guest cluster PVC, as the external-resizer only reports it
// in an event.
func (c *controller) expansionQuotaDenied(ctx context.Context, svPVC *v1.PersistentVolumeClaim,
	size string, err error) error {
	quotaErr := storageQuotaDeniedError("Volume expansion", "volume "+svPVC.Name, c.supervisorNamespace,
		ptr.Deref(svPVC.Spec.StorageClassName, ""), size, err)
	guestPVCNamespace, guestPVCName := guestPVCFromSupervisorPVC(svPVC)
	setGuestPVCProvisioningError(ctx, c.guestClient, guestPVCNamespace, guestPVCName,
		storageQuotaDeniedAnnotation(err))
	return quotaErr
}

// patchGuestPVCProvisioningError sets (message != nil) or removes (message == nil) the
// AnnKeyProvisioningError annotation on the guest cluster PVC using a JSON merge patch.
func patchGuestPVCProvisioningError(ctx context.Context, guestClient clientset.Interface,
	pvcNamespace, pvcName string, message *string) {
	log := logger.GetLogger(ctx)
	if guestClient == nil || pvcNamespace == "" || pvcName == "" {
		return
	}
	patch := map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": map[string]interface{}{
				common.AnnKeyProvisioningError: message,
			},
		},
	}
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		log.Errorf("failed to marshal %s annotation patch for guest PVC %s/%s. Error: %+v",
			common.AnnKeyProvisioningError, pvcNamespace, pvcName, err)
		return
	}
	_, err = guestClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Patch(ctx, pvcName,
		types.MergePatchType, patchBytes, metav1.PatchOptions{})
	if err != nil {
		log.Errorf("failed to update %s annotation on guest PVC %s/%s. Error: %+v",
			common.AnnKeyProvisioningError, pvcNamespace, pvcName, err)
	}
}

// getProvisionTimeoutInMin() return the timeout for volume provision.
// If environment variable PROVISION_TIMEOUT_MINUTES is set and valid,
// return the interval value read from environment variable
// otherwise, use the default timeout 4 mins
func getProvisionTimeoutInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	provisionTimeoutInMin := defaultProvisionTimeoutInMin
	if v := os.Getenv("PROVISION_TIMEOUT_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf(" provisionTimeout set in env variable PROVISION_TIMEOUT_MINUTES %s "+
					"is equal or less than 0, will use the default timeout", v)
			} else {
				provisionTimeoutInMin = value
				log.Infof("provisionTimeout is set to %d minutes", provisionTimeoutInMin)
			}
		} else {
			log.Warnf("provisionTimeout set in env variable PROVISION_TIMEOUT_MINUTES %s is invalid, "+
				"will use the default timeout", v)
		}
	}
	return provisionTimeoutInMin
}

// getSnapshotTimeoutInMin return the timeout for volume snapshot.
// If environment variable SNAPSHOT_TIMEOUT_MINUTES is set and valid,
// return the interval value read from environment variable
// otherwise, use the default timeout 4 mins
func getSnapshotTimeoutInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	snapshotTimeoutInMin := defaultSnapshotTimeoutInMin
	if v := os.Getenv("SNAPSHOT_TIMEOUT_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf(" snapshotTimeout set in env variable SNAPSHOT_TIMEOUT_MINUTES %s "+
					"is equal or less than 0, will use the default timeout", v)
			} else {
				snapshotTimeoutInMin = value
				log.Infof("snapshotTimeout is set to %d minutes", snapshotTimeoutInMin)
			}
		} else {
			log.Warnf("snapshotTimeout set in env variable SNAPSHOT_TIMEOUT_MINUTES %s is invalid, "+
				"will use the default timeout", v)
		}
	}
	return snapshotTimeoutInMin
}

// getResizeTimeoutInMin returns the timeout for volume resize.
// If environment variable RESIZE_TIMEOUT_MINUTES is set and valid,
// return the interval value read from environment variable
// otherwise, use the default timeout 4 mins
func getResizeTimeoutInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	resizeTimeoutInMin := defaultResizeTimeoutInMin
	if v := os.Getenv("RESIZE_TIMEOUT_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf("resizeTimeout set in env variable RESIZE_TIMEOUT_MINUTES %s is equal or less than 0, "+
					"will use the default timeout of %d minutes", v, resizeTimeoutInMin)
			} else {
				resizeTimeoutInMin = value
				log.Infof("resizeTimeout is set to %d minutes", resizeTimeoutInMin)
			}
		} else {
			log.Warnf("resizeTimeout set in env variable RESIZE_TIMEOUT_MINUTES %s is invalid, "+
				"will use the default timeout of %d minutes", v, resizeTimeoutInMin)
		}
	}
	return resizeTimeoutInMin
}

// getAttacherTimeoutInMin() return the timeout for volume attach and detach.
// If environment variable ATTACHER_TIMEOUT_MINUTES is set and valid,
// return the interval value read from environment variable
// otherwise, use the default timeout 4 mins
func getAttacherTimeoutInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	attacherTimeoutInMin := defaultAttacherTimeoutInMin
	if v := os.Getenv("ATTACHER_TIMEOUT_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf("attacherTimeout set in env variable ATTACHER_TIMEOUT_MINUTES %s is equal or less than 0, "+
					"will use the default timeout", v)
			} else {
				attacherTimeoutInMin = value
				log.Infof("attacherTimeout is set to %d minutes", attacherTimeoutInMin)
			}
		} else {
			log.Warnf("attacherTimeout set in env variable ATTACHER_TIMEOUT_MINUTES %s is invalid, "+
				"will use the default timeout", v)
		}
	}
	return attacherTimeoutInMin
}

// getModifyVolumeTimeoutInMin returns the timeout for ModifyVolume completion.
// If MODIFY_VOLUME_TIMEOUT_MINUTES is set and valid, that value is used.
// Otherwise falls back to modifyVolumeTimeoutInMin (overridable in tests) or the default of 4 minutes.
func getModifyVolumeTimeoutInMin(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	if v := os.Getenv("MODIFY_VOLUME_TIMEOUT_MINUTES"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf("modifyVolumeTimeout set in env variable MODIFY_VOLUME_TIMEOUT_MINUTES %s is equal or less than 0, "+
					"will use the default timeout of %d minutes", v, modifyVolumeTimeoutInMin)
			} else {
				log.Infof("modifyVolumeTimeout is set to %d minutes", value)
				return value
			}
		} else {
			log.Warnf("modifyVolumeTimeout set in env variable MODIFY_VOLUME_TIMEOUT_MINUTES %s is invalid, "+
				"will use the default timeout of %d minutes", v, modifyVolumeTimeoutInMin)
		}
	}
	return modifyVolumeTimeoutInMin
}

// vmWatchErrorEventError reports a watch.Error event, which carries a
// *metav1.Status explaining why the watch itself failed (e.g. an expired
// resourceVersion). Uses codes.Unavailable, not Internal: the attach/detach
// may still be in progress via VirtualMachine.Spec.Volumes, so sidecars must
// keep retrying rather than treat this as final.
func vmWatchErrorEventError(ctx context.Context, operation string, vmName string, obj runtime.Object) (string, error) {
	log := logger.GetLogger(ctx)
	msg := fmt.Sprintf("watch on virtualmachine %q failed while waiting for volume %s to complete", vmName, operation)
	if watchStatus, ok := obj.(*metav1.Status); ok {
		msg = fmt.Sprintf("%s: %s", msg, watchStatus.Message)
	}
	msg += ". The operation may still be in progress."
	log.Error(msg)
	return csifault.CSIInternalFault, status.Error(codes.Unavailable, msg)
}

// vmWatchClosedError reports the VirtualMachine watch closing (context done or
// watch timeout) without observing the expected state. Uses codes.Canceled or
// codes.DeadlineExceeded, not Internal: the volume may still be reconciling via
// VirtualMachine.Spec.Volumes, so sidecars must keep retrying rather than treat
// this as final.
func vmWatchClosedError(ctx context.Context, operation string, vmName string) (string, error) {
	log := logger.GetLogger(ctx)
	code := codes.DeadlineExceeded
	var msg string
	switch ctx.Err() {
	case context.Canceled:
		code = codes.Canceled
		msg = fmt.Sprintf("watch on virtualmachine %q was cancelled while waiting for volume %s to complete. "+
			"The operation may still be in progress.", vmName, operation)
	case context.DeadlineExceeded:
		msg = fmt.Sprintf("context deadline exceeded while watching virtualmachine %q for volume %s to complete. "+
			"The operation may still be in progress.", vmName, operation)
	default:
		msg = fmt.Sprintf("watch on virtualmachine %q timed out after %d minute(s) waiting for volume %s to "+
			"complete. The operation may still be in progress.", vmName, getAttacherTimeoutInMin(ctx), operation)
	}
	log.Error(msg)
	return csifault.CSIInternalFault, status.Error(code, msg)
}

// volumeAttachmentName returns the name of the VolumeAttachment object that the
// Kubernetes attach/detach controller creates for the given volume handle, CSI
// driver and node. The name is a deterministic hash of those three values,
// mirroring getAttachmentName() in k8s.io/kubernetes/pkg/volume/csi, which lets
// callers look the object up directly instead of listing every VolumeAttachment
// in the cluster.
func volumeAttachmentName(volumeHandle, driverName, nodeName string) string {
	return fmt.Sprintf("csi-%x", sha256.Sum256([]byte(volumeHandle+driverName+nodeName)))
}

// matchedVolumeAttachment remembers, for the duration of one ControllerPublishVolume
// call, the VolumeAttachment that isAttachStillRequested found by scanning, so
// that later checks can fetch it by name instead of scanning again.
type matchedVolumeAttachment struct {
	name string
	uid  types.UID
}

// isAttachStillRequested checks the VolumeAttachment still exists before we add
// the volume to VirtualMachine.Spec.Volumes. That's desired state vm-operator
// keeps reconciling regardless of this RPC's outcome, so writing it after the
// VolumeAttachment is gone would strand the volume attached with nothing left
// to detach it. Fails open: only a definitive NotFound blocks the attach, so a
// transient API error or missing RBAC rule doesn't fail a legitimate request.
//
// The VolumeAttachment is first looked up by the name the attach/detach controller
// would give it. Other clients may create VolumeAttachments for this driver under
// different names (e.g. Portworx creates "va-pvc-<pv uid>"), so when that name is
// not found we fall back to matching on attacher, node and the PV's volume handle.
// Without the fallback every attach driven by such a VolumeAttachment would be
// reported as no longer requested.
//
// The fallback has to list VolumeAttachments and PersistentVolumes, so the match
// is recorded in matched, which the caller keeps for the whole RPC. Subsequent
// checks then cost a single GET, and scan again only if that object is gone.
func (c *controller) isAttachStillRequested(ctx context.Context, volumeHandle, nodeName string,
	matched *matchedVolumeAttachment) bool {
	log := logger.GetLogger(ctx)
	if matched.name != "" {
		va, err := c.guestClient.StorageV1().VolumeAttachments().Get(ctx, matched.name, metav1.GetOptions{})
		if err == nil && va.UID == matched.uid {
			return true
		}
		if err != nil && !apierrors.IsNotFound(err) {
			log.Warnf("failed to get VolumeAttachment %q for volume %q on node %q, proceeding with attach. Error: %v",
				matched.name, volumeHandle, nodeName, err)
			return true
		}
		// Deleted, or deleted and recreated under the same name: look again.
		*matched = matchedVolumeAttachment{}
	}
	vaName := volumeAttachmentName(volumeHandle, csitypes.Name, nodeName)
	_, err := c.guestClient.StorageV1().VolumeAttachments().Get(ctx, vaName, metav1.GetOptions{})
	if err == nil {
		return true
	}
	if !apierrors.IsNotFound(err) {
		log.Warnf("failed to get VolumeAttachment %q for volume %q on node %q, proceeding with attach. Error: %v",
			vaName, volumeHandle, nodeName, err)
		return true
	}
	// Scan the apiserver's watch cache first (resourceVersion "0"), which is cheap
	// but may lag. A miss is confirmed with a consistent read, so that a stale
	// cache can never make a live request look abandoned.
	for _, resourceVersion := range []string{"0", ""} {
		found, err := c.findVolumeAttachmentForVolume(ctx, volumeHandle, nodeName, resourceVersion)
		if err != nil {
			log.Warnf("failed to look up a VolumeAttachment by volume %q and node %q, "+
				"proceeding with attach. Error: %v", volumeHandle, nodeName, err)
			return true
		}
		if found != nil {
			*matched = *found
			return true
		}
	}
	log.Infof("VolumeAttachment %q for volume %q on node %q no longer exists, "+
		"attach is no longer requested", vaName, volumeHandle, nodeName)
	return false
}

// findVolumeAttachmentForVolume returns a VolumeAttachment of this driver that
// targets nodeName and refers to a PersistentVolume whose CSI volume handle is
// volumeHandle, regardless of the VolumeAttachment's name, or nil if there is
// none. It issues at most two LIST calls however many VolumeAttachments the node
// has: PersistentVolumes are listed once rather than fetched per VolumeAttachment.
func (c *controller) findVolumeAttachmentForVolume(ctx context.Context, volumeHandle, nodeName,
	resourceVersion string) (*matchedVolumeAttachment, error) {
	listOptions := metav1.ListOptions{ResourceVersion: resourceVersion}
	vas, err := c.guestClient.StorageV1().VolumeAttachments().List(ctx, listOptions)
	if err != nil {
		return nil, err
	}
	// PV name -> VolumeAttachment of this driver on nodeName.
	candidates := make(map[string]*matchedVolumeAttachment)
	for i := range vas.Items {
		va := &vas.Items[i]
		if va.Spec.Attacher != csitypes.Name || va.Spec.NodeName != nodeName ||
			va.Spec.Source.PersistentVolumeName == nil {
			continue
		}
		candidates[*va.Spec.Source.PersistentVolumeName] = &matchedVolumeAttachment{name: va.Name, uid: va.UID}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	pvs, err := c.guestClient.CoreV1().PersistentVolumes().List(ctx, listOptions)
	if err != nil {
		return nil, err
	}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name || pv.Spec.CSI.VolumeHandle != volumeHandle {
			continue
		}
		if match, ok := candidates[pv.Name]; ok {
			return match, nil
		}
	}
	return nil, nil
}

func constructListSnapshotEntry(vs snap.VolumeSnapshot) *csi.ListSnapshotsResponse_Entry {
	snapshotCreateTimeInProto := timestamppb.New(vs.Status.CreationTime.Time)
	snapshotSize := vs.Status.RestoreSize.Value()
	volumeID := *vs.Spec.Source.PersistentVolumeClaimName
	csiSnapshotInfo := &csi.Snapshot{
		SnapshotId:     vs.Name,
		SourceVolumeId: volumeID,
		CreationTime:   snapshotCreateTimeInProto,
		SizeBytes:      snapshotSize,
		ReadyToUse:     true,
	}
	entry := &csi.ListSnapshotsResponse_Entry{
		Snapshot: csiSnapshotInfo,
	}
	return entry
}
