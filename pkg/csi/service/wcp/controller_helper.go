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

package wcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/container-storage-interface/spec/lib/go/csi"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/property"
	"github.com/vmware/govmomi/vim25/mo"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	api "k8s.io/kubernetes/pkg/apis/core"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	spv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/storagepool/cns/v1alpha1"
	wcpcapv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/wcpcapabilities/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

// validateCreateBlockReqParam is a helper function used to validate the parameter
// name received in the CreateVolume request for block volumes on WCP CSI driver.
// Returns true if the parameter name is valid, false otherwise.
func validateCreateBlockReqParam(paramName, value string) bool {
	return paramName == common.AttributeStoragePolicyID ||
		paramName == common.AttributeFsType ||
		paramName == common.AttributeStorageTopologyType ||
		paramName == common.AttributeStoragePool ||
		paramName == common.AttributePvName ||
		paramName == common.AttributePvcName ||
		paramName == common.AttributePvcNamespace ||
		paramName == common.AttributeStorageClassName ||
		paramName == common.AttributeIsLinkedCloneKey ||
		paramName == common.AttributeHostLocalTopology ||
		(paramName == common.AttributeHostLocal && strings.EqualFold(value, "true")) ||
		(paramName == common.AttributeHostLocalPolicy && strings.EqualFold(value, "true"))
}

const (
	spTypePrefix          = "cns.vmware.com/"
	spTypeKey             = spTypePrefix + "StoragePoolType"
	vmwareSystemVMUUIDAnn = "vmware-system-vm-uuid"
)

// validateCreateFileReqParam is a helper function used to validate the parameter
// name received in the CreateVolume request for file volumes on WCP CSI driver
// Returns true if the parameter name is valid, false otherwise.
func validateCreateFileReqParam(paramName, value string) bool {
	return paramName == common.AttributeStoragePolicyID ||
		paramName == common.AttributeStorageTopologyType ||
		paramName == common.AttributeFsType ||
		paramName == common.AttributePvName ||
		paramName == common.AttributePvcName ||
		paramName == common.AttributePvcNamespace ||
		paramName == common.AttributeStorageClassName ||
		paramName == common.AttributeIsLinkedCloneKey
}

// validateWCPCreateVolumeRequest is the helper function to validate
// CreateVolumeRequest for WCP CSI driver.
// Function returns error if validation fails otherwise returns nil.
// TODO: Need to remove AttributeHostLocal after external provisioner stops
// sending this parameter.
func validateWCPCreateVolumeRequest(ctx context.Context, req *csi.CreateVolumeRequest, isBlockRequest bool) error {
	// Get create params.
	params := req.GetParameters()
	for paramName, value := range params {
		paramName = strings.ToLower(paramName)
		if isBlockRequest && !validateCreateBlockReqParam(paramName, value) {
			msg := fmt.Sprintf("Volume parameter %s is not a valid WCP CSI parameter for block volumes", paramName)
			return status.Error(codes.InvalidArgument, msg)
		} else if !isBlockRequest && !validateCreateFileReqParam(paramName, value) {
			msg := fmt.Sprintf("Volume parameter %s is not a valid WCP CSI parameter for file volumes", paramName)
			return status.Error(codes.InvalidArgument, msg)
		}
	}
	return validateCreateVolumeRequestInWcp(ctx, req)
}

// fullCloneRequest returns a copy of a linked clone CreateVolumeRequest that asks for a full clone instead: the
// linked clone parameter is removed. The original request is left unchanged.
func fullCloneRequest(req *csi.CreateVolumeRequest) *csi.CreateVolumeRequest {
	fullClone := proto.Clone(req).(*csi.CreateVolumeRequest)
	// Parameter names are matched case-insensitively, as createBlockVolume does.
	for name := range fullClone.Parameters {
		if strings.ToLower(name) == common.AttributeIsLinkedCloneKey {
			delete(fullClone.Parameters, name)
		}
	}
	return fullClone
}

// Read the current capability only on the typed fault path so enablement and disablement
// take effect without a controller restart.
func (c *controller) supportsLinkedCloneFallback(ctx context.Context) (bool, error) {
	capabilities := &wcpcapv1alpha1.Capabilities{}
	err := c.capabilitiesClient.Get(ctx, ctrlclient.ObjectKey{Name: common.WCPCapabilitiesCRName}, capabilities)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return capabilities.Status.Supervisor[common.SupportsCnsLinkedCloneNotSupportedFault].Activated, nil
}

// recordLinkedCloneFallback records on the PVC that CSI creates a full clone for it instead of the linked clone it asks
// for. The retries of CreateVolume for the PVC still carry the linked clone parameter, so without the record they
// would treat the full clone as a linked clone. It is called before the full clone is created, so that the record is
// there for every retry that can find the full clone.
//
// It adds one annotation with a merge patch, so it neither conflicts with other writers of the PVC nor touches
// anything else on it, and it is safe to repeat.
func (c *controller) recordLinkedCloneFallback(ctx context.Context, pvcName, pvcNamespace string) error {
	if pvcName == "" || pvcNamespace == "" {
		return fmt.Errorf("the PVC name %q or namespace %q is empty", pvcName, pvcNamespace)
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{common.AnnKeyLinkedCloneFallback: "true"},
		},
	})
	if err != nil {
		return err
	}
	_, err = c.k8sClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Patch(ctx, pvcName, types.MergePatchType,
		patch, metav1.PatchOptions{})
	return err
}

// isLinkedCloneFallbackRecorded returns true if recordLinkedCloneFallback was called for the PVC. It reads the PVC
// from the API server, because a read from the informer cache can miss a record that was just written. A PVC that does
// not exist, or that cannot be named, has no record: createBlockVolume handles a missing PVC where it needs one.
func (c *controller) isLinkedCloneFallbackRecorded(ctx context.Context, pvcName, pvcNamespace string) (bool, error) {
	if pvcName == "" || pvcNamespace == "" {
		return false, nil
	}
	pvc, err := c.k8sClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return common.IsLinkedCloneFallback(pvc), nil
}

// validateWCPDeleteVolumeRequest is the helper function to validate
// DeleteVolumeRequest for WCP CSI driver.
// Function returns error if validation fails otherwise returns nil.
func validateWCPDeleteVolumeRequest(ctx context.Context, req *csi.DeleteVolumeRequest) error {
	return common.ValidateDeleteVolumeRequest(ctx, req)
}

// validateWCPControllerPublishVolumeRequest is the helper function to validate
// ControllerPublishVolumeRequest for WCP CSI driver. Function returns error if
// validation fails otherwise returns nil.
func validateWCPControllerPublishVolumeRequest(ctx context.Context, req *csi.ControllerPublishVolumeRequest) error {
	return validateControllerPublishVolumeRequesInWcp(ctx, req)
}

// validateWCPControllerUnpublishVolumeRequest is the helper function to
// validate ControllerUnpublishVolumeRequest for WCP CSI driver. Function
// returns error if validation fails otherwise returns nil.
func validateWCPControllerUnpublishVolumeRequest(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) error {
	return common.ValidateControllerUnpublishVolumeRequest(ctx, req)
}

// validateWCPControllerExpandVolumeRequest is the helper function to validate
// ExpandVolumeRequest for WCP CSI driver. cnsVolumeType is the volume type resolved from the
// volume id and isLegacyFileExpansionEnabled is the state of the LegacyVsanFileShareExpansion
// FSS. Function returns error if validation fails otherwise returns nil.
func validateWCPControllerExpandVolumeRequest(ctx context.Context, req *csi.ControllerExpandVolumeRequest,
	manager *common.Manager, cnsVolumeType string, isOnlineExpansionEnabled bool,
	isLegacyFileExpansionEnabled bool) error {
	log := logger.GetLogger(ctx)
	if err := validateControllerExpandVolumeRequestInWcp(ctx, req, cnsVolumeType,
		isLegacyFileExpansionEnabled); err != nil {
		return err
	}

	// Legacy vSAN file service volumes are NFS shares, not disks attached to VMs,
	// so the offline-expansion attach check below does not apply to them.
	if cnsVolumeType == common.FileVolumeType {
		return nil
	}

	if !isOnlineExpansionEnabled {
		var nodes []*vsphere.VirtualMachine

		// TODO: Currently we only check if disk is attached to TKG nodes
		// We need to check if the disk is attached to a PodVM as well.

		// Get datacenter object from config.
		vc, err := common.GetVCenter(ctx, manager)
		if err != nil {
			return logger.LogNewErrorCodef(log, codes.Internal,
				"failed to get vcenter object with error: %+v", err)
		}
		dc := &vsphere.Datacenter{
			Datacenter: object.NewDatacenter(vc.Client.Client,
				vimtypes.ManagedObjectReference{
					Type:  "Datacenter",
					Value: vc.Config.DatacenterPaths[0],
				}),
			VirtualCenterHost: vc.Config.Host,
		}

		// Create client to list VMs from the supervisor cluster API server.
		cfg, err := config.GetConfig()
		if err != nil {
			return logger.LogNewErrorCodef(log, codes.Internal,
				"failed to get config with error: %+v", err)
		}
		vmOperatorClient, err := k8s.NewClientForGroup(ctx, cfg, vmoperatortypes.GroupName)
		if err != nil {
			return logger.LogNewErrorCodef(log, codes.Internal,
				"failed to get client for group %s with error: %+v", vmoperatortypes.GroupName, err)
		}
		vmList, err := utils.ListVirtualMachinesAllNamespaces(ctx, vmOperatorClient)
		if err != nil {
			return logger.LogNewErrorCodef(log, codes.Internal,
				"failed to list virtualmachines with error: %+v", err)
		}

		// Get BIOS UUID from VMs to create VirtualMachine object.
		for _, vmInstance := range vmList.Items {
			biosUUID := vmInstance.Status.BiosUUID
			vm, err := dc.GetVirtualMachineByUUID(ctx, biosUUID, false)
			if err != nil {
				return logger.LogNewErrorCodef(log, codes.Internal,
					"failed to get vm with biosUUID: %q with error: %+v", biosUUID, err)
			}
			nodes = append(nodes, vm)
		}

		return common.IsOnlineExpansion(ctx, req.GetVolumeId(), nodes)
	}
	return nil
}

// validateWCPCreateSnapshotRequest is the helper function to
// validate CreateSnapshotRequest for CSI driver.
// Function returns error if validation fails otherwise returns nil.
func validateWCPCreateSnapshotRequest(ctx context.Context, req *csi.CreateSnapshotRequest) error {
	log := logger.GetLogger(ctx)
	volumeID := req.GetSourceVolumeId()
	if len(volumeID) == 0 {
		return logger.LogNewErrorCode(log, codes.InvalidArgument,
			"CreateSnapshot Source Volume ID must be provided")
	}

	if len(req.Name) == 0 {
		return logger.LogNewErrorCode(log, codes.InvalidArgument,
			"Snapshot name must be provided")
	}
	return nil
}

// validateWCPListSnapshotRequest validates ListSnapshotRequest on supervisor
func validateWCPListSnapshotRequest(ctx context.Context, req *csi.ListSnapshotsRequest) error {
	log := logger.GetLogger(ctx)
	maxEntries := req.MaxEntries
	if maxEntries < 0 {
		return logger.LogNewErrorCodef(log, codes.InvalidArgument,
			"ListSnapshots MaxEntries: %d cannot be negative", maxEntries)
	}
	// validate the starting token by verifying that it can be converted to a int
	if req.StartingToken != "" {
		_, err := strconv.Atoi(req.StartingToken)
		if err != nil {
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"ListSnapshots StartingToken: %s cannot be parsed", req.StartingToken)
		}
	}
	// validate snapshot-id conforms to vSphere CSI driver format if specified.
	// The expected format is "fcd-id+snapshot-id"
	if req.SnapshotId != "" {
		// check for the delimiter "+" in the snapshot-id.
		check := strings.Contains(req.SnapshotId, common.VSphereCSISnapshotIdDelimiter)
		if !check {
			return logger.LogNewErrorCodef(log, codes.InvalidArgument,
				"ListSnapshots SnapshotId: %s is incorrectly formatted for vSphere CSI driver",
				req.SnapshotId)
		}
	}
	return nil
}

// getHostMOID returns the ESX host moid for the given node, read from the
// Node object's host-moid annotation.
func getHostMOID(ctx context.Context, nodeName string) (string, error) {
	log := logger.GetLogger(ctx)
	// Read the Node's host-moid annotation directly rather than over the
	// K8sCloudOperator gRPC service.
	c, err := newK8sClient(ctx)
	if err != nil {
		return "", logger.LogNewErrorCode(log, codes.Internal, "failed to create kubernetes client")
	}

	node, err := c.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return "", logger.LogNewErrorCodef(log, codes.Internal,
			"failed to get node %q. Error: %+v", nodeName, err)
	}

	hostMoid, ok := node.Annotations[common.HostMoidAnnotationKey]
	if !ok {
		return "", logger.LogNewErrorCodef(log, codes.NotFound,
			"%q annotation not found on node %q", common.HostMoidAnnotationKey, nodeName)
	}

	log.Infof("Got host-moid: %s annotation on node %s", hostMoid, nodeName)
	return hostMoid, nil
}

// getDatacenterFromConfig gets the vcenter-datacenter where WCP PodVM cluster
// is deployed.
func getDatacenterFromConfig(cfg *cnsconfig.Config) (map[string]string, error) {
	vcdcMap := make(map[string]string)
	vcdcListMap, err := getVCDatacentersFromConfig(cfg)
	if err != nil {
		return vcdcMap, err
	}
	if len(vcdcListMap) != 1 {
		return vcdcMap, fmt.Errorf("found %d vCenter instances in the vsphere config. "+
			"WCP Cluster can be deployed in only one VC", len(vcdcListMap))
	}

	for vcHost, dcList := range vcdcListMap {
		if len(dcList) > 1 {
			return vcdcMap, fmt.Errorf("found more than one datacenter instances: %+v for vcHost: %s. "+
				"WCP Cluster can be deployed in only one datacenter", dcList, vcHost)
		}
		vcdcMap[vcHost] = dcList[0]
	}
	return vcdcMap, nil
}

// GetVCDatacenters returns list of datacenters for each registered vCenter.
func getVCDatacentersFromConfig(cfg *cnsconfig.Config) (map[string][]string, error) {
	var err error
	vcdcMap := make(map[string][]string)
	for host, value := range cfg.VirtualCenter {
		key := host.String()
		dcList := strings.Split(value.Datacenters, ",")
		for _, dc := range dcList {
			dcMoID := strings.TrimSpace(dc)
			if dcMoID != "" {
				vcdcMap[key] = append(vcdcMap[key], dcMoID)
			}
		}
	}
	if len(vcdcMap) == 0 {
		err = errors.New("unable to get vCenter datacenters from the vsphere config: " +
			"no datacenter is set for any vCenter")
	}
	return vcdcMap, err
}

// getVMByInstanceUUIDInDatacenter gets the VM with the given instance UUID
// in datacenter specified using datacenter moref value.
func getVMByInstanceUUIDInDatacenter(ctx context.Context,
	vc *vsphere.VirtualCenter,
	datacenter string,
	vmInstanceUUID string) (*vsphere.VirtualMachine, error) {
	log := logger.GetLogger(ctx)
	if vc != nil && vc.Client != nil && vc.Client.Client != nil && vc.Config != nil {
		var (
			dc *vsphere.Datacenter
			vm *vsphere.VirtualMachine
		)
		dc = &vsphere.Datacenter{
			Datacenter: object.NewDatacenter(vc.Client.Client,
				vimtypes.ManagedObjectReference{
					Type:  "Datacenter",
					Value: datacenter,
				}),
			VirtualCenterHost: vc.Config.Host,
		}
		// Get VM by UUID from datacenter.
		vm, err := dc.GetVirtualMachineByUUID(ctx, vmInstanceUUID, true)
		if err != nil {
			log.Errorf("failed to find the VM from the VM Instance UUID: %s in datacenter: %+v with err: %+v",
				vmInstanceUUID, dc, err)
			return nil, err
		}
		return vm, nil
	} else {
		return nil, vsphere.ErrInvalidVC
	}
}

// getDatastoreURLFromStoragePool returns the datastoreUrl that the given
// StoragePool represents.
func getDatastoreURLFromStoragePool(ctx context.Context, spName string) (string, error) {
	// Get a config to talk to the apiserver.
	cfg, err := config.GetConfig()
	if err != nil {
		return "", fmt.Errorf("failed to get Kubernetes config. Err: %+v", err)
	}

	// create a new StoragePool client.
	c, err := k8s.NewClientForGroup(ctx, cfg, spv1alpha1.SchemeGroupVersion.Group)
	if err != nil {
		return "", fmt.Errorf("failed to create StoragePool client using config. Err: %+v", err)
	}

	sp := &spv1alpha1.StoragePool{}
	// Get StoragePool with spName.
	err = c.Get(ctx, types.NamespacedName{Name: spName}, sp)
	if err != nil {
		return "", fmt.Errorf("failed to get StoragePool with name %s: %+v", spName, err)
	}

	// extract the datastoreUrl field.
	datastoreURL, found := sp.Spec.Parameters["datastoreUrl"]
	if !found {
		return "", fmt.Errorf("failed to find datastoreUrl in the spec parameters of StoragePool %s", spName)
	}

	return datastoreURL, nil
}

// getStoragePoolInfo returns the accessibleNodes and the storage-pool-type
// pertaining to the given StoragePool.
func getStoragePoolInfo(ctx context.Context, spName string) ([]string, string, error) {
	// Get a config to talk to the apiserver.
	cfg, err := config.GetConfig()
	if err != nil {
		return nil, "", fmt.Errorf("failed to get Kubernetes config. Err: %+v", err)
	}

	// Create a new StoragePool client.
	c, err := k8s.NewClientForGroup(ctx, cfg, spv1alpha1.SchemeGroupVersion.Group)
	if err != nil {
		return nil, "", fmt.Errorf("failed to create StoragePool client using config. Err: %+v", err)
	}

	// Get StoragePool with spName.
	sp := &spv1alpha1.StoragePool{}
	err = c.Get(ctx, types.NamespacedName{Name: spName}, sp)
	if err != nil {
		return nil, "", fmt.Errorf("failed to get StoragePool with name %s: %+v", spName, err)
	}

	// Extract the accessibleNodes field.
	if len(sp.Status.AccessibleNodes) == 0 {
		return nil, "", fmt.Errorf("failed to find accessible nodes in StoragePool %s", spName)
	}

	// Get the storage pool type.
	poolType, found := sp.ObjectMeta.Labels[spTypeKey]
	if !found {
		return nil, "", fmt.Errorf("failed to find pool type in StoragePool %s", spName)
	}

	return sp.Status.AccessibleNodes, poolType, nil
}

// isValidAccessibilityRequirements validates if the given accessibility
// requirement has the necessary elements in it.
func isValidAccessibilityRequirement(topologyRequirement *csi.TopologyRequirement) bool {
	if topologyRequirement == nil || topologyRequirement.GetPreferred() == nil {
		return false
	}
	return true
}

// getOverlappingNodes returns the list of nodes that is present both in the
// accessibleNodes of the storagePool and the host names present provided in
// the preferred segment of accessibility requirements.
func getOverlappingNodes(accessibleNodes []string, topologyRequirement *csi.TopologyRequirement) ([]string, error) {
	var overlappingNodes []string
	noOverLappingNodes := true
	accessibleNodeMap := make(map[string]bool)
	for _, node := range accessibleNodes {
		accessibleNodeMap[node] = true
	}
	for _, topology := range topologyRequirement.GetPreferred() {
		hostname := topology.Segments[v1.LabelHostname]
		if accessibleNodeMap[hostname] {
			// Found an overlapping node.
			noOverLappingNodes = false
			overlappingNodes = append(overlappingNodes, hostname)
		}
	}
	if noOverLappingNodes {
		return nil, fmt.Errorf("couldn't find any overlapping node as accessible nodes present in storage pool " +
			"and hostnames provided in accessibility requirements are disjoint")
	}
	return overlappingNodes, nil
}

// checkTopologyKeysFromAccessibilityReqs checks if the topology requirement contains zone or hostname labels.
func checkTopologyKeysFromAccessibilityReqs(topologyRequirement *csi.TopologyRequirement) (bool, bool) {
	var hostnameLabelPresent, zoneLabelPresent bool

	if topologyRequirement == nil || topologyRequirement.GetPreferred() == nil {
		return hostnameLabelPresent, zoneLabelPresent
	}
	for _, topology := range topologyRequirement.GetPreferred() {
		segments := topology.GetSegments()
		if _, exists := segments[v1.LabelHostname]; exists {
			hostnameLabelPresent = true
		}
		if _, exists := segments[v1.LabelTopologyZone]; exists {
			zoneLabelPresent = true
		}
		// If both zone and hostname labels are present, exit the loop and return.
		if hostnameLabelPresent && zoneLabelPresent {
			return hostnameLabelPresent, zoneLabelPresent
		}
	}
	return hostnameLabelPresent, zoneLabelPresent
}

// getHostMoRefsForHostLocalVolume collects the kubernetes.io/hostname values present in the
// topology requirement's Preferred segments and resolves each to its ESX HostSystem MoRef using
// the node name -> host MoID map maintained by the container orchestrator (no per-call rebuild).
// The returned host MoRefs are supplied to CNS as the candidate host set for a host-local volume:
// a single host for WaitForFirstConsumer (Case A) where the pod is already scheduled, or the full
// candidate set for Immediate binding (Case B) where CNS selects the final host.
//
// It also returns a request-scoped map of host MoID -> {zone, hostname} harvested from the same
// Preferred segments. Since CNS always selects from the candidate hosts supplied here, this map lets
// the caller resolve the accessible topology of the CNS-selected host with a pure in-memory lookup,
// avoiding any vCenter call.
func getHostMoRefsForHostLocalVolume(ctx context.Context,
	topologyRequirement *csi.TopologyRequirement,
	nodeNameToID map[string]string) ([]vimtypes.ManagedObjectReference, map[string]map[string]string, error) {
	log := logger.GetLogger(ctx)
	if topologyRequirement == nil || len(topologyRequirement.GetPreferred()) == 0 {
		return nil, nil, logger.LogNewErrorCode(log, codes.InvalidArgument,
			"host-local volume provisioning requires an accessibility requirement with hostname information")
	}

	seen := make(map[string]struct{})
	var hostMoRefs []vimtypes.ManagedObjectReference
	hostMoIDToTopology := make(map[string]map[string]string)
	for _, topology := range topologyRequirement.GetPreferred() {
		segments := topology.GetSegments()
		hostname, ok := segments[v1.LabelHostname]
		if !ok || hostname == "" {
			continue
		}
		normalizedHostname := strings.ToLower(hostname)
		if _, dup := seen[normalizedHostname]; dup {
			continue
		}
		seen[normalizedHostname] = struct{}{}
		hostMoID, found := nodeNameToID[normalizedHostname]
		if !found {
			return nil, nil, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to resolve ESX host MoID for node %q while provisioning host-local volume", hostname)
		}
		hostMoRefs = append(hostMoRefs, vimtypes.ManagedObjectReference{Type: "HostSystem", Value: hostMoID})
		// Record the zone + hostname for this host from the same Preferred segment. Both keys are
		// expected to be present for host-local provisioning.
		hostTopology := map[string]string{v1.LabelHostname: hostname}
		if zone, hasZone := segments[v1.LabelTopologyZone]; hasZone && zone != "" {
			hostTopology[v1.LabelTopologyZone] = zone
		}
		hostMoIDToTopology[hostMoID] = hostTopology
	}
	if len(hostMoRefs) == 0 {
		return nil, nil, logger.LogNewErrorCode(log, codes.InvalidArgument,
			"host-local volume provisioning requires at least one hostname in the accessibility requirement")
	}
	return hostMoRefs, hostMoIDToTopology, nil
}

// getHostLocalAccessibleTopology returns the topology segment map (zone + hostname) to publish as PV
// node affinity for the host that CNS selected for a host-local volume. CNS always selects from the
// candidate hosts supplied at CreateVolume time, so the host's zone and hostname are already known
// from the request-scoped hostMoID -> {zone, hostname} map built in getHostMoRefsForHostLocalVolume.
// This is a pure in-memory lookup, with no vCenter call.
func getHostLocalAccessibleTopology(ctx context.Context, hostRef vimtypes.ManagedObjectReference,
	hostMoIDToTopology map[string]map[string]string) (map[string]string, error) {
	log := logger.GetLogger(ctx)

	segments, ok := hostMoIDToTopology[hostRef.Value]
	if !ok {
		return nil, logger.LogNewErrorf(log,
			"host %q selected by CNS is not among the candidate hosts supplied for the volume", hostRef.Value)
	}
	if segments[v1.LabelHostname] == "" || segments[v1.LabelTopologyZone] == "" {
		return nil, logger.LogNewErrorf(log,
			"incomplete topology (zone/hostname) for host %q selected by CNS: %+v", hostRef.Value, segments)
	}
	return segments, nil
}

// datastoreHostMounts returns the ESX hosts that mount the given datastore. Declared as a
// variable so tests can substitute a fake implementation without a live vCenter.
var datastoreHostMounts = func(ctx context.Context,
	dsInfo *vsphere.DatastoreInfo) ([]vimtypes.DatastoreHostMount, error) {
	var dsMo mo.Datastore
	if err := dsInfo.Properties(ctx, dsInfo.Reference(), []string{"host"}, &dsMo); err != nil {
		return nil, err
	}
	return dsMo.Host, nil
}

// isHostExclusiveDatastore reports whether the datastore is mounted by exactly one ESX host.
// Host-local storage policies place volumes on such host-exclusive datastores; a datastore
// shared across the hosts of a cluster reports more than one mount.
func isHostExclusiveDatastore(ctx context.Context, dsInfo *vsphere.DatastoreInfo) (bool, error) {
	log := logger.GetLogger(ctx)
	hostMounts, err := datastoreHostMounts(ctx, dsInfo)
	if err != nil {
		return false, logger.LogNewErrorf(log,
			"failed to retrieve host mounts for datastore %q: %v", dsInfo.Info.Url, err)
	}
	if len(hostMounts) == 0 {
		return false, logger.LogNewErrorf(log, "datastore %q has no host mounts", dsInfo.Info.Url)
	}
	return len(hostMounts) == 1, nil
}

// getDatastoresAccessibleToHost returns the datastores mounted by the given ESX host. Used to
// constrain a restore from a host-exclusive datastore to destinations that host can reach, so the
// disk copy has a host in common with the source.
func getDatastoresAccessibleToHost(ctx context.Context, vc *vsphere.VirtualCenter,
	hostMoRef vimtypes.ManagedObjectReference) ([]*vsphere.DatastoreInfo, error) {
	host := &vsphere.HostSystem{
		HostSystem: object.NewHostSystem(vc.Client.Client, hostMoRef),
	}
	return vsphere.GetAllAccessibleDatastoresForHosts(ctx, []*vsphere.HostSystem{host})
}

// narrowToSnapshotSourceHost reduces the candidate host set of a host-local volume to the single
// host that owns the snapshot's source volume. That host is the only one that can run the restore
// copy, so it must be one of the hosts the accessibility requirement allows.
func narrowToSnapshotSourceHost(ctx context.Context, candidates []vimtypes.ManagedObjectReference,
	sourceHost vimtypes.ManagedObjectReference) ([]vimtypes.ManagedObjectReference, error) {
	log := logger.GetLogger(ctx)
	for _, candidate := range candidates {
		if candidate.Value == sourceHost.Value {
			return []vimtypes.ManagedObjectReference{candidate}, nil
		}
	}
	return nil, logger.LogNewErrorCodef(log, codes.InvalidArgument,
		"host %q owning the source volume of the snapshot is not among the candidate hosts %v "+
			"allowed by the accessibility requirement; the restore can only run on that host",
		sourceHost.Value, candidates)
}

// resolveHostLocalAccessibleTopologySegments returns the topology segments (zone + hostname) to
// publish as PV node affinity for a host-local volume.
//
// For ordinary host-local volumes, the segments come from the selected host, obtained from the CNS
// placement result or recovered from the backing datastore.
//
// For linked-clone host-local volumes, CNS is instead supplied `datastores` (CNS rejects `hosts` when
// creating a linked clone), so the placement result never reports a selected host. The target host is
// nonetheless already known deterministically: it's the same host as the source volume, i.e. the
// single candidate host resolved from the accessibility requirement (hostMoRefs).
func resolveHostLocalAccessibleTopologySegments(ctx context.Context, isLinkedCloneRequest bool,
	hostMoRefs []vimtypes.ManagedObjectReference, hostMoIDToTopology map[string]map[string]string,
	selectedHost *vimtypes.ManagedObjectReference, volumeID string) (map[string]string, error) {
	log := logger.GetLogger(ctx)
	if isLinkedCloneRequest {
		if len(hostMoRefs) != 1 {
			return nil, logger.LogNewErrorf(log, "expected exactly one candidate host for host-local "+
				"linked clone volume %q, got %d", volumeID, len(hostMoRefs))
		}
		return getHostLocalAccessibleTopology(ctx, hostMoRefs[0], hostMoIDToTopology)
	}
	if selectedHost == nil {
		return nil, logger.LogNewErrorf(log, "CNS did not return a host in the placement result "+
			"for host-local volume %q", volumeID)
	}
	return getHostLocalAccessibleTopology(ctx, *selectedHost, hostMoIDToTopology)
}

// GetVolumeToHostMapping returns a map containing VM MoID to host MoID and VolumeID
// and VM MoID. This map is constructed by fetching all virtual machines belonging to each host.
// Look up for VMs will be performed in the supplied list of clusterComputeResourceMoIds
func (c *controller) GetVolumeToHostMapping(ctx context.Context,
	clusterComputeResourceMoIds []string) (map[string]string, map[string]string, error) {
	log := logger.GetLogger(ctx)
	vmMoIDToHostMoID := make(map[string]string)
	volumeIDVMMap := make(map[string]string)

	// Get VirtualCenter object
	vc, err := common.GetVCenter(ctx, c.manager)
	if err != nil {
		log.Errorf("GetVcenter error %v", err)
		return nil, nil, fmt.Errorf("failed to get vCenter from Manager, err: %v", err)
	}

	var vmRefs []vimtypes.ManagedObjectReference
	for _, clusterMoId := range clusterComputeResourceMoIds {
		// Get all the hosts belonging to the cluster
		hostSystems, err := vc.GetHostsByCluster(ctx, clusterMoId)
		if err != nil {
			errMsg := fmt.Sprintf("failed to get hosts for cluster %s: %v", clusterMoId, err)
			log.Error(errMsg)
			return nil, nil, fmt.Errorf("%s", errMsg)
		}
		// Get all the virtual machines belonging to all the hosts
		vms, err := vc.GetAllVirtualMachines(ctx, hostSystems)
		if err != nil {
			errMsg := fmt.Sprintf("failed to get VMs from cluster %s: %v", clusterMoId, err)
			log.Error(errMsg)
			return nil, nil, fmt.Errorf("%s", errMsg)
		}
		for _, vm := range vms {
			vmRefs = append(vmRefs, vm.Reference())
		}
	}
	properties := []string{"runtime.host", "config.hardware"}
	pc := property.DefaultCollector(vc.Client.Client)
	// Obtain host MoID and virtual disk ID
	var vmMoList []mo.VirtualMachine
	err = pc.Retrieve(ctx, vmRefs, properties, &vmMoList)
	if err != nil {
		log.Errorf("Error while retrieving host properties, err: %v", err)
		return vmMoIDToHostMoID, volumeIDVMMap, err
	}

	// Iterate through all the VMs and build the vmMoIDToHostMoID map
	// and the volumeID to VMMoiD map
	for _, info := range vmMoList {
		vmMoID := info.Reference().Value

		if info.Runtime.Host != nil {
			vmMoIDToHostMoID[vmMoID] = info.Runtime.Host.Reference().Value
		}
		if info.Config == nil {
			continue
		}
		devices := info.Config.Hardware.Device
		vmDevices := object.VirtualDeviceList(devices)
		for _, device := range vmDevices {
			if virtualDisk, ok := device.(*vimtypes.VirtualDisk); ok {
				if virtualDisk.VDiskId != nil {
					volumeIDVMMap[virtualDisk.VDiskId.Id] = vmMoID
				}
			}
		}
	}
	return vmMoIDToHostMoID, volumeIDVMMap, nil
}

// getVolumeIDToVMMap returns the csi list volume response by computing the volumeID to nodeNames map for
// fake attached volumes and non-fake attached volumes.
func getVolumeIDToVMMap(ctx context.Context, volumeIDs []string, vmMoidToHostMoid,
	volumeIDToVMMap map[string]string) (*csi.ListVolumesResponse, error) {
	log := logger.GetLogger(ctx)
	response := &csi.ListVolumesResponse{}

	allFakeAttachMarkedVolumes := commonco.ContainerOrchestratorUtility.GetFakeAttachedVolumes(ctx, volumeIDs)
	fakeAttachedVolumes := make([]string, 0)
	for volumeID, isfakeAttached := range allFakeAttachMarkedVolumes {
		if isfakeAttached {
			fakeAttachedVolumes = append(fakeAttachedVolumes, volumeID)
		}
	}

	// Process fake attached volumes
	log.Debugf("Fake attached volumes %v", fakeAttachedVolumes)
	volumeIDToNodesMap := commonco.ContainerOrchestratorUtility.GetNodesForVolumes(ctx, fakeAttachedVolumes)
	for volumeID, publishedNodeIDs := range volumeIDToNodesMap {
		volume := &csi.Volume{
			VolumeId: volumeID,
		}
		volumeStatus := &csi.ListVolumesResponse_VolumeStatus{
			PublishedNodeIds: publishedNodeIDs,
		}
		entry := &csi.ListVolumesResponse_Entry{
			Volume: volume,
			Status: volumeStatus,
		}
		response.Entries = append(response.Entries, entry)
	}

	// Fail rather than answer from a partial ownership view. A host missing from the map
	// drops every volume attached on it from the response, and a consumer reading
	// published_node_ids cannot tell that apart from those volumes having been detached.
	hostNames, err := commonco.ContainerOrchestratorUtility.GetNodeIDtoNameMap(ctx)
	if err != nil {
		log.Errorf("failed to resolve host ownership for ListVolumes: %v", err)
		return nil, fmt.Errorf("failed to resolve host ownership for ListVolumes: %w", err)
	}
	if len(hostNames) == 0 {
		log.Errorf("no hostnames found in the NodeIDtoName map")
		return nil, fmt.Errorf("no hostnames found in the NodeIDtoName map; " +
			"the node-to-name map is empty (possibly no node has registered yet)")
	}

	for volumeID, VMMoID := range volumeIDToVMMap {
		isFakeAttached, exists := allFakeAttachMarkedVolumes[volumeID]
		// If we do not find this entry in the input list obtained from CNS
		//, then we do not bother adding it to the result since, CNS is not aware
		// of this volume. Also, if it is fake attached volume we have handled it
		// above so we will not add it to the response here.
		if !exists || isFakeAttached {
			continue
		}

		hostMoID, ok := vmMoidToHostMoid[VMMoID]
		if !ok {
			continue
		}

		hostName, ok := hostNames[hostMoID]
		if !ok {
			continue
		}
		publishedNodeIDs := make([]string, 0)
		publishedNodeIDs = append(publishedNodeIDs, hostName)
		volume := &csi.Volume{
			VolumeId: volumeID,
		}
		volumeStatus := &csi.ListVolumesResponse_VolumeStatus{
			PublishedNodeIds: publishedNodeIDs,
		}
		entry := &csi.ListVolumesResponse_Entry{
			Volume: volume,
			Status: volumeStatus,
		}
		response.Entries = append(response.Entries, entry)
	}
	return response, nil
}

// IsFileVolumeRequest checks whether the request is to create a CNS file volume.
func isFileVolumeRequestInWcp(ctx context.Context, capabilities []*csi.VolumeCapability) bool {
	for _, capability := range capabilities {
		if capability.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY ||
			capability.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER ||
			capability.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER {
			if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SharedDiskFss) {
				if _, ok := capability.GetAccessType().(*csi.VolumeCapability_Block); !ok {
					return true
				}
			} else {
				return true
			}
		}
	}
	return false
}

// IsSharedRawBlockRequest returns true if the given volume has Block capability and
// can be accessed by multiple nodes when the shared disk feature is enabled.
func isSharedRawBlockRequest(ctx context.Context, capabilities []*csi.VolumeCapability) bool {
	if !commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SharedDiskFss) {
		return false
	}

	for _, capability := range capabilities {
		if capability.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY ||
			capability.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER ||
			capability.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER {
			if _, ok := capability.GetAccessType().(*csi.VolumeCapability_Block); ok {
				return true
			}
		}
	}
	return false
}

// isValidVolumeCapabilities helps validate the given volume capabilities
// based on volume type.
func isValidVolumeCapabilitiesInWcp(ctx context.Context, volCaps []*csi.VolumeCapability) error {
	// File volume
	if isFileVolumeRequestInWcp(ctx, volCaps) {
		return validateVolumeCapabilitiesInWcp(ctx, volCaps, common.MultiNodeVolumeCaps, common.FileVolumeType)
	}

	// Raw block volume
	if isSharedRawBlockRequest(ctx, volCaps) {
		return validateVolumeCapabilitiesInWcp(ctx, volCaps, common.MultiNodeVolumeCaps, common.BlockVolumeType)
	}

	// Block volume
	return validateVolumeCapabilitiesInWcp(ctx, volCaps, common.BlockVolumeCaps, common.BlockVolumeType)
}

// validateVolumeCapabilitiesInWcp validates the access mode in given volume
// capabilities in validAccessModes for WCP cluster.
func validateVolumeCapabilitiesInWcp(ctx context.Context, volCaps []*csi.VolumeCapability,
	validAccessModes []csi.VolumeCapability_AccessMode_Mode, volumeType string) error {

	log := logger.GetLogger(ctx)
	isSharedDiskEnabled := commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.SharedDiskFss)

	// Validate if all capabilities of the volume are supported.
	for _, volCap := range volCaps {
		found := false
		for _, validAccessMode := range validAccessModes {
			if volCap.AccessMode.GetMode() == validAccessMode {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%s access mode is not supported for %q volumes",
				csi.VolumeCapability_AccessMode_Mode_name[int32(volCap.AccessMode.GetMode())], volumeType)
		}

		if isSharedDiskEnabled && volumeType == common.BlockVolumeType {
			if volCap.GetBlock() != nil {
				log.Debugf("Raw Block volume. FsType should be empty")
				// For raw bloack volume, fsType should be empty
				if volCap.GetMount() == nil {
					return nil
				}
				if volCap.GetMount() != nil && volCap.GetMount().FsType != "" {
					return fmt.Errorf("raw block volume mode is not supported with fsType %s",
						volCap.GetMount().FsType)
				}
				return nil
			}
		}

		if volCap.AccessMode.Mode == csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER {
			// For ReadWriteOnce access mode we only support following filesystems:
			// ext3, ext4, xfs for Linux and ntfs for Windows.
			if volCap.GetMount() != nil && !(volCap.GetMount().FsType == common.Ext4FsType ||
				volCap.GetMount().FsType == common.Ext3FsType || volCap.GetMount().FsType == common.XFSType ||
				strings.ToLower(volCap.GetMount().FsType) == common.NTFSFsType || volCap.GetMount().FsType == "") {
				return fmt.Errorf("fstype %s not supported for ReadWriteOnce volume creation",
					volCap.GetMount().FsType)
			}
		} else if volCap.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY ||
			volCap.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER ||
			volCap.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER {
			// For ReadWriteMany or ReadOnlyMany access modes we only support nfs or nfs4 filesystem.
			// external-provisioner sets default fstype as ext4 when none is specified in StorageClass,
			// but we overwrite it to nfs4 while mounting the volume.
			if volCap.GetMount() != nil && !(volCap.GetMount().FsType == common.NfsV4FsType ||
				volCap.GetMount().FsType == common.NfsFsType || volCap.GetMount().FsType == common.Ext4FsType ||
				volCap.GetMount().FsType == "") {
				return fmt.Errorf("fstype %s not supported for ReadWriteMany or ReadOnlyMany volume creation",
					volCap.GetMount().FsType)
			} else if !isSharedDiskEnabled && volCap.GetBlock() != nil {
				// Raw Block volumes are not supported with ReadWriteMany or ReadOnlyMany access modes,
				return fmt.Errorf("block volume mode is not supported for ReadWriteMany or ReadOnlyMany " +
					"volume creation")
			}
		}
	}
	return nil
}

// validateCreateVolumeRequestInWcp is the helper function to validate
// CreateVolumeRequest for all block controllers.
// Function returns error if validation fails otherwise returns nil.
func validateCreateVolumeRequestInWcp(ctx context.Context, req *csi.CreateVolumeRequest) error {
	log := logger.GetLogger(ctx)
	// Volume Name.
	volName := req.GetName()
	if len(volName) == 0 {
		return logger.LogNewErrorCode(log, codes.InvalidArgument,
			"volume name is a required parameter; the CreateVolume request has no name")
	}
	// Validate Volume Capabilities.
	volCaps := req.GetVolumeCapabilities()
	if len(volCaps) == 0 {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "volume capabilities not provided")
	}
	if err := isValidVolumeCapabilitiesInWcp(ctx, volCaps); err != nil {
		return logger.LogNewErrorCodef(log, codes.InvalidArgument, "volume capability not supported: %v", err)
	}
	return nil
}

// validateControllerExpandVolumeRequestInWcp is the helper function to validate
// ControllerExpandVolumeRequest for block and legacy vSAN file service volumes.
// cnsVolumeType is the volume type resolved from the volume id and
// isLegacyFileExpansionEnabled is the state of the LegacyVsanFileShareExpansion FSS.
// Function returns error if validation fails otherwise returns nil.
func validateControllerExpandVolumeRequestInWcp(ctx context.Context, req *csi.ControllerExpandVolumeRequest,
	cnsVolumeType string, isLegacyFileExpansionEnabled bool) error {
	log := logger.GetLogger(ctx)
	// Check for required parameters.
	if len(req.GetVolumeId()) == 0 {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "volume id is a required parameter")
	} else if req.GetCapacityRange() == nil {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "capacity range is a required parameter")
	} else if req.GetCapacityRange().GetRequiredBytes() < 0 || req.GetCapacityRange().GetLimitBytes() < 0 {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "capacity ranges values cannot be negative")
	}
	// Validate Volume Capabilities.
	volCaps := req.GetVolumeCapability()
	if volCaps == nil {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "volume capabilities is a required parameter")
	}

	if cnsVolumeType == common.FileVolumeType {
		// GetCnsVolumeType also reports FVS ("fv:") ids as file volumes. Only legacy vSAN file
		// service volumes ("file:<uuid>") may be expanded here, and only when the
		// LegacyVsanFileShareExpansion FSS is enabled. FVS volumes are expanded through the
		// FileVolume CR before this validation, so an FVS id that reaches it is not a legacy volume.
		if common.IsFVSVolumeHandle(req.GetVolumeId()) || !isLegacyFileExpansionEnabled {
			return logger.LogNewErrorCode(log, codes.Unimplemented,
				"volume expansion is only supported for block volume type")
		}
		return nil
	}
	// A file volume capability on a block volume id is not a legacy vSAN file service volume.
	if isFileVolumeRequestInWcp(ctx, []*csi.VolumeCapability{volCaps}) {
		return logger.LogNewErrorCodef(log, codes.Unimplemented,
			"volume expansion is not supported for a file volume capability on block volume %q",
			req.GetVolumeId())
	}

	return nil
}

// isNodeExpansionRequired returns whether kubelet must grow the filesystem on
// the node after a successful controller expansion. Raw block volumes and
// legacy vSAN file service (NFS) volumes do not need a node-side step.
func isNodeExpansionRequired(cnsVolumeType string, volCap *csi.VolumeCapability) bool {
	if cnsVolumeType == common.FileVolumeType {
		return false
	}
	if _, ok := volCap.GetAccessType().(*csi.VolumeCapability_Block); ok {
		return false
	}
	return true
}

// validateControllerPublishVolumeRequestInWcp is the helper function to validate
// ControllerPublishVolumeRequest for all block controllers.
// Function returns error if validation fails otherwise returns nil.
func validateControllerPublishVolumeRequesInWcp(ctx context.Context, req *csi.ControllerPublishVolumeRequest) error {
	log := logger.GetLogger(ctx)
	// Check for required parameters.
	if len(req.VolumeId) == 0 {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "volume ID is a required parameter")
	} else if len(req.NodeId) == 0 {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "node ID is a required parameter")
	}
	volCap := req.GetVolumeCapability()
	if volCap == nil {
		return logger.LogNewErrorCode(log, codes.InvalidArgument, "volume capability not provided")
	}
	caps := []*csi.VolumeCapability{volCap}
	if err := isValidVolumeCapabilitiesInWcp(ctx, caps); err != nil {
		return logger.LogNewErrorCodef(log, codes.InvalidArgument, "volume capability not supported: %v", err)
	}
	return nil
}

var newK8sClient = k8s.NewClient

// getPodVMUUID returns the UUID of the VM(running on the node) on which the pod that is trying to
// use the volume is scheduled.
func getPodVMUUID(ctx context.Context, volumeID, nodeName string) (string, error) {
	log := logger.GetLogger(ctx)
	// get the PVC using the cache in the orchestrator
	pvcName, pvcNamespace, ok := commonco.ContainerOrchestratorUtility.GetPVCNameFromCSIVolumeID(volumeID)
	if !ok {
		return "", logger.LogNewErrorCodef(log, codes.Internal,
			"failed to get PVC name from volumeID %q", volumeID)
	}

	log.Infof("found pvc %q in namespace %q for CSI volume %q", pvcName, pvcNamespace, volumeID)
	c, err := newK8sClient(ctx)
	if err != nil {
		return "", logger.LogNewErrorCode(log, codes.Internal, "failed to create kubernetes client")
	}

	// --field-selector spec.nodeName=<nodeName>,status.phase=Pending
	list, err := c.CoreV1().Pods(pvcNamespace).List(ctx, metav1.ListOptions{
		FieldSelector: fields.AndSelectors(
			fields.SelectorFromSet(fields.Set{"spec.nodeName": nodeName}),
			fields.SelectorFromSet(fields.Set{"status.phase": string(api.PodPending)}),
		).String(),
	})
	if err != nil {
		return "", logger.LogNewErrorCodef(log, codes.Internal,
			"listing pods in the namespace %q failed with err %s", pvcNamespace, err)
	}

	for _, pod := range list.Items {
		log.Debugf("Checking pod %q in namespace %q for PVC %q", pod.Name, pod.Namespace, pvcName)
		for _, volume := range pod.Spec.Volumes {
			if volume.VolumeSource.PersistentVolumeClaim == nil ||
				volume.VolumeSource.PersistentVolumeClaim.ClaimName != pvcName {
				continue
			}

			log.Infof("found pod %s in namespace %s using PVC %s running on node %s",
				pod.Name, pod.Namespace, pvcName, nodeName)
			if val, ok := pod.Annotations[vmwareSystemVMUUIDAnn]; ok {
				log.Infof("%s annotation with value %s found on pod %s", vmwareSystemVMUUIDAnn, val, pod.Name)
				return val, nil
			} else {
				return "", logger.LogNewErrorCodef(log, codes.NotFound,
					"%q annotation not found on pod %q", vmwareSystemVMUUIDAnn, pod.Name)
			}
		}
	}
	return "", logger.LogNewErrorCodef(log, codes.NotFound,
		"failed to find pod for pvc %q in the namespace %q", pvcName, pvcNamespace)
}

// GetAccessibleTopologies returns a list of CSI topology segments based on the clusters where the volume is accessible.
func GetAccessibleTopologies(volumeClusters []vimtypes.ManagedObjectReference,
	azClusterMap map[string][]string) []*csi.Topology {
	zoneSet := make(map[string]struct{})
	for _, clusterRef := range volumeClusters {
		for zone, clusters := range azClusterMap {
			for _, azCluster := range clusters {
				if azCluster == clusterRef.Value {
					zoneSet[zone] = struct{}{}
					break
				}
			}
		}
	}
	var topologies []*csi.Topology
	for zone := range zoneSet {
		topologies = append(topologies, &csi.Topology{
			Segments: map[string]string{
				v1.LabelTopologyZone: zone,
			},
		})
	}
	return topologies
}

// GetZonesFromAccessibilityRequirements returns zones from the supplied topologyRequirement received in the
// CreateVolume Request
func GetZonesFromAccessibilityRequirements(ctx context.Context,
	topologyRequirement *csi.TopologyRequirement) ([]string, error) {
	log := logger.GetLogger(ctx)
	if topologyRequirement == nil {
		return nil, fmt.Errorf("topologyRequirement must not be nil; " +
			"the CreateVolume request did not carry topology information from csi-provisioner")
	}
	zoneKey := "topology.kubernetes.io/zone"
	var zones []string
	// Process Preferred topologies
	// We use external provisioner with --strict-topology
	// for strict-topology Requisite = Preferred = Selected node topology
	// so only traversing Preferred topologyRequirement
	for _, topology := range topologyRequirement.Preferred {
		if zone, ok := topology.Segments[zoneKey]; ok {
			zones = append(zones, zone)
		}
	}
	if len(zones) == 0 {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to retrieve zones: no %q segment found in the preferred topologies of the request", zoneKey)
	}
	return zones, nil
}

// getPVCVolumeAttributesClassName returns spec.volumeAttributesClassName of the given PVC, or "" if unset.
func getPVCVolumeAttributesClassName(ctx context.Context, k8sClient kubernetes.Interface,
	namespace, name string) (string, error) {
	if k8sClient == nil {
		return "", fmt.Errorf("kubernetes client is not initialized")
	}
	if namespace == "" || name == "" {
		return "", fmt.Errorf("PVC name and namespace must be provided, got %q/%q", namespace, name)
	}
	pvc, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	if pvc.Spec.VolumeAttributesClassName == nil {
		return "", nil
	}
	return *pvc.Spec.VolumeAttributesClassName, nil
}

// getPersistedQuotaOwner returns the storage policy ID and VolumeAttributesClass name recorded in the quota
// details of the named CnsVolumeOperationRequest, i.e. the owner the operation was reserved and charged
// against. If they are not available, it returns the given defaults.
func getPersistedQuotaOwner(ctx context.Context, store cnsvolumeoperationrequest.VolumeOperationRequest,
	name, defaultPolicyID, defaultVACName string) (string, string) {
	log := logger.GetLogger(ctx)
	if store == nil {
		return defaultPolicyID, defaultVACName
	}
	details, err := store.GetRequestDetails(ctx, name)
	if err != nil {
		log.Warnf("getPersistedQuotaOwner: failed to get CnsVolumeOperationRequest %q, using policy %q VAC %q. "+
			"Error: %v", name, defaultPolicyID, defaultVACName, err)
		return defaultPolicyID, defaultVACName
	}
	if details == nil || details.QuotaDetails == nil || details.QuotaDetails.StoragePolicyId == "" {
		return defaultPolicyID, defaultVACName
	}
	policyID, vacName := details.QuotaDetails.StoragePolicyId, details.QuotaDetails.VolumeAttributesClassName
	if policyID != defaultPolicyID || vacName != defaultVACName {
		log.Infof("getPersistedQuotaOwner: CnsVolumeOperationRequest %q was charged to policy %q VAC %q, not "+
			"policy %q VAC %q of this request", name, policyID, vacName, defaultPolicyID, defaultVACName)
	}
	return policyID, vacName
}

// getSnapshotLimitForNamespace reads the snapshot limit from ConfigMap in the namespace.
// Returns the effective limit after applying defaults and absolute max clamping.
func getSnapshotLimitForNamespace(ctx context.Context, k8sClient kubernetes.Interface, namespace string) (int, error) {
	log := logger.GetLogger(ctx)

	// Get ConfigMap from the namespace
	cm, err := k8sClient.CoreV1().ConfigMaps(namespace).Get(ctx, common.ConfigMapCSILimits, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			// ConfigMap not found, use default
			log.Infof("getSnapshotLimitForNamespace: ConfigMap %s not found in namespace %s, using default: %d",
				common.ConfigMapCSILimits, namespace, common.DefaultMaxSnapshotsPerVolume)
			return common.DefaultMaxSnapshotsPerVolume, nil
		}
		// Other error occurred
		log.Errorf("getSnapshotLimitForNamespace: failed to get ConfigMap %s in namespace %s, err: %v",
			common.ConfigMapCSILimits, namespace, err)
		return 0, err
	}

	// Check if the key exists in ConfigMap data
	limitStr, exists := cm.Data[common.ConfigMapKeyMaxSnapshotsPerVolume]
	if !exists {
		// Key not found in ConfigMap, fail the request
		errMsg := fmt.Sprintf("ConfigMap %s exists in namespace %s but is missing required key '%s'. "+
			"The default limit is used only when the ConfigMap is not found",
			common.ConfigMapCSILimits, namespace, common.ConfigMapKeyMaxSnapshotsPerVolume)
		log.Errorf("getSnapshotLimitForNamespace: %s", errMsg)
		return 0, errors.New(errMsg)
	}

	// Parse the limit value
	limit, err := strconv.Atoi(limitStr)
	if err != nil || limit < 0 {
		// Invalid value, fail the request
		errMsg := fmt.Sprintf(
			"ConfigMap %s in namespace %s has invalid value '%s' for key '%s': must be a non-negative integer",
			common.ConfigMapCSILimits, namespace, limitStr, common.ConfigMapKeyMaxSnapshotsPerVolume)
		log.Errorf("getSnapshotLimitForNamespace: %s", errMsg)
		return 0, errors.New(errMsg)
	}

	// Clamp to absolute max if exceeded
	if limit > common.AbsoluteMaxSnapshotsPerVolume {
		log.Warnf(
			"getSnapshotLimitForNamespace: namespace %s ConfigMap limit %d exceeds absolute max %d, clamping to absolute max",
			namespace, limit, common.AbsoluteMaxSnapshotsPerVolume)
		return common.AbsoluteMaxSnapshotsPerVolume, nil
	}

	log.Infof("getSnapshotLimitForNamespace: namespace %s snapshot limit from ConfigMap: %d", namespace, limit)
	return limit, nil
}
