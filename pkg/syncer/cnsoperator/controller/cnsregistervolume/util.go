/*
Copyright 2020 The Kubernetes Authors.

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
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/object"
	"github.com/vmware/govmomi/vim25/mo"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"
	ctrlruntimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	cnsregistervolumev1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsregistervolume/v1alpha1"
	cnsstoragepolicyquotasv1alpha3 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/storagepolicy/v1alpha3"
	volumes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	// Suffix with each storage class resource on the quota.
	// https://kubernetes.io/docs/concepts/policy/resource-quotas/#storage-resource-quota
	scResourceNameSuffix = ".storageclass.storage.k8s.io/requests.storage"
)

var (
	// Supported data source types for PVCs
	supportedDataSourceTypes = []struct {
		apiGroup string
		kind     string
	}{
		{"vmoperator.vmware.com", "VirtualMachine"},
	}
)

// isDatastoreAccessibleToCluster verifies if the datastoreUrl is accessible to
// cluster with clusterID.
func isDatastoreAccessibleToCluster(ctx context.Context, vc *vsphere.VirtualCenter,
	clusterID string, datastoreURL string) bool {
	log := logger.GetLogger(ctx)
	sharedDatastores, _, err := vsphere.GetCandidateDatastoresInCluster(ctx, vc, clusterID, false)
	if err != nil {
		log.Errorf("Failed to get candidate datastores for cluster: %s with err: %+v", clusterID, err)
		return false
	}
	for _, ds := range sharedDatastores {
		if ds.Info.Url == datastoreURL {
			log.Infof("Found datastoreUrl: %s is accessible to cluster: %s", datastoreURL, clusterID)
			return true
		}
	}
	return false
}

// getCandidateDatastoresInClusterFn is the function used to fetch datastores for
// a cluster. It is a variable so that tests can substitute a fake implementation
// without needing gomonkey.
var getCandidateDatastoresInClusterFn = vsphere.GetCandidateDatastoresInCluster

// isDatastoreAccessibleToAZClusters verifies if the datastoreUrl is accessible to
// any of the az cluster for the given azClustersMap.
func isDatastoreAccessibleToAZClusters(ctx context.Context, vc *vsphere.VirtualCenter,
	azClustersMap map[string][]string, datastoreURL string) bool {
	log := logger.GetLogger(ctx)
	for _, clusterIDs := range azClustersMap {
		for _, clusterID := range clusterIDs {
			sharedDatastores, _, err := getCandidateDatastoresInClusterFn(ctx, vc, clusterID, false)
			if err != nil {
				log.Warnf("Failed to get candidate datastores for cluster: %s with err: %+v", clusterID, err)
				continue
			}
			for _, ds := range sharedDatastores {
				if ds.Info.Url == datastoreURL {
					log.Infof("Found datastoreUrl: %s is accessible to cluster: %s", datastoreURL, clusterID)
					return true
				}
			}
		}
	}
	return false
}

// buildClusterToZoneMap inverts the AvailabilityZone -> clusters map (zone -> []clusterMoID)
// into a clusterMoID -> zone map, used to derive the zone of a host-local volume from the
// cluster its backing ESX host belongs to.
func buildClusterToZoneMap(azClustersMap map[string][]string) map[string]string {
	clusterToZone := make(map[string]string)
	for zone, clusters := range azClustersMap {
		for _, cluster := range clusters {
			clusterToZone[cluster] = zone
		}
	}
	return clusterToZone
}

// checkDatastorePolicyCompatibilityFn allows tests to substitute the PBM compatibility check.
var checkDatastorePolicyCompatibilityFn = checkDatastorePolicyCompatibility

// checkDatastorePolicyCompatibility reports whether the given datastore is PBM-compatible with
// the storage policy, using vc.PbmCheckCompatibility. A datastore is compatible when its MoRef
// appears in the policy's compatible-datastore set (hubs with no compatibility error).
func checkDatastorePolicyCompatibility(ctx context.Context, vc *vsphere.VirtualCenter,
	dsInfo *vsphere.DatastoreInfo, storagePolicyID string) (bool, error) {
	log := logger.GetLogger(ctx)
	compat, err := vc.PbmCheckCompatibility(ctx,
		[]vimtypes.ManagedObjectReference{dsInfo.Reference()}, storagePolicyID)
	if err != nil {
		return false, logger.LogNewErrorf(log,
			"failed to check PBM compatibility of datastore %q with policy %q: %v",
			dsInfo.Info.Url, storagePolicyID, err)
	}
	for _, hub := range compat.CompatibleDatastores() {
		if hub.HubId == dsInfo.Reference().Value {
			return true, nil
		}
	}
	return false, nil
}

// getHostLocalAccessibleTopologyFn is the function used to resolve the accessible
// topology of a host-local volume. It is a variable so that tests can substitute a
// fake implementation without needing gomonkey.
var getHostLocalAccessibleTopologyFn = getHostLocalAccessibleTopology

// getHostLocalAccessibleTopology returns the PV node-affinity topology segments for a
// host-local volume, pinned to the single ESX host that mounts the datastore, and the MoID of
// that host:
//   - PodVM v2 capability disabled: {topology.kubernetes.io/zone, kubernetes.io/hostname}, and an
//     empty host MoID.
//   - PodVM v2 capability enabled: {topology.kubernetes.io/zone} only, and the host MoID. An ESX
//     host may then be represented by a VirtualNode, so the PV must not name a Supervisor Node; the
//     caller records the host in the PV pin annotation, the PV volume attribute and the PVC mirror.
//
// Derivation (per feature requirements):
//   - host: Datastore.host[0] — the first host mount of the datastore. With PodVM v2 it must also
//     be the only one: the host is pinned by MoID, so a datastore mounted by more than one host is
//     ambiguous and is rejected.
//   - hostname (PodVM v2 disabled): the kubernetes.io/hostname value for that host.
//   - zone: derived from the cluster the host belongs to (host.parent) via clusterToZone,
//     which is the inverted AvailabilityZone -> clusters map.
//
// Registration cannot proceed if any segment cannot be derived, so this returns an error
// (not an empty result) when the datastore has no host mount, has more than one host mount
// (PodVM v2 enabled), the host has no matching supervisor node (PodVM v2 disabled), or the host's
// cluster has no zone mapping.
func getHostLocalAccessibleTopology(ctx context.Context, vc *vsphere.VirtualCenter,
	dsInfo *vsphere.DatastoreInfo, clusterToZone map[string]string) ([]map[string]string, string, error) {
	log := logger.GetLogger(ctx)

	// Datastore.host[0]: the ESX host that mounts the host-local datastore.
	var dsMo mo.Datastore
	if err := dsInfo.Properties(ctx, dsInfo.Reference(), []string{"host"}, &dsMo); err != nil {
		return nil, "", logger.LogNewErrorf(log,
			"failed to retrieve host mounts for datastore %q: %v", dsInfo.Info.Url, err)
	}
	if len(dsMo.Host) == 0 {
		return nil, "", logger.LogNewErrorf(log,
			"host-local datastore %q has no host mounts", dsInfo.Info.Url)
	}
	podVMV2 := commonco.ContainerOrchestratorUtility.IsPodVMV2EnabledAtStartup(ctx)
	if podVMV2 && len(dsMo.Host) != 1 {
		return nil, "", logger.LogNewErrorf(log,
			"host-local datastore %q must be mounted by exactly one ESX host, found %d",
			dsInfo.Info.Url, len(dsMo.Host))
	}
	hostRef := dsMo.Host[0].Key

	// hostname: reverse the node-name -> host-MoID map to resolve the host to its node name,
	// which is the kubernetes.io/hostname value on a supervisor. Not used with PodVM v2.
	hostname := ""
	if !podVMV2 {
		nodeNameToHostMoID := commonco.ContainerOrchestratorUtility.GetNodeNameToHostMoIDMap(ctx)
		for nodeName, hostMoID := range nodeNameToHostMoID {
			if hostMoID == hostRef.Value {
				hostname = nodeName
				break
			}
		}
		if hostname == "" {
			return nil, "", logger.LogNewErrorf(log,
				"failed to resolve kubernetes.io/hostname for ESX host %q backing host-local datastore %q",
				hostRef.Value, dsInfo.Info.Url)
		}
	}

	// zone: derive from the cluster the host belongs to (host.parent).
	hostObj := object.NewHostSystem(vc.Client.Client, hostRef)
	var hostMo mo.HostSystem
	if err := hostObj.Properties(ctx, hostRef, []string{"parent"}, &hostMo); err != nil {
		return nil, "", logger.LogNewErrorf(log,
			"failed to retrieve parent cluster for ESX host %q: %v", hostRef.Value, err)
	}
	if hostMo.Parent == nil {
		return nil, "", logger.LogNewErrorf(log,
			"ESX host %q backing host-local datastore %q has no parent cluster", hostRef.Value, dsInfo.Info.Url)
	}
	zone, ok := clusterToZone[hostMo.Parent.Value]
	if !ok || zone == "" {
		return nil, "", logger.LogNewErrorf(log,
			"no zone mapping found for cluster %q (host %q); host-local registration requires a "+
				"zone derived from the host's cluster", hostMo.Parent.Value, hostRef.Value)
	}

	segment := map[string]string{
		v1.LabelTopologyZone: zone,
	}
	hostMoID := ""
	if podVMV2 {
		hostMoID = hostRef.Value
		log.Infof("host-local datastore %q resolved to host %q in cluster %q, topology: %+v",
			dsInfo.Info.Url, hostRef.Value, hostMo.Parent.Value, segment)
	} else {
		segment[v1.LabelHostname] = hostname
		log.Infof("host-local datastore %q resolved to host %q (node %q) in cluster %q, topology: %+v",
			dsInfo.Info.Url, hostRef.Value, hostname, hostMo.Parent.Value, segment)
	}
	return []map[string]string{segment}, hostMoID, nil
}

// setHostLocalPVMetadata records the backing host of a host-local volume on a PV.
func setHostLocalPVMetadata(pv *v1.PersistentVolume, hostMoID string) {
	if pv.Annotations == nil {
		pv.Annotations = make(map[string]string)
	}
	pv.Annotations[common.AnnPodVMHostPinned] = hostMoID
	if pv.Spec.CSI.VolumeAttributes == nil {
		pv.Spec.CSI.VolumeAttributes = make(map[string]string)
	}
	pv.Spec.CSI.VolumeAttributes[common.AnnESXiHostMoID] = hostMoID
}

// pvHostnameAffinity returns the kubernetes.io/hostname values that a PV's required node affinity
// selects, or nil when it has no hostname term.
func pvHostnameAffinity(pv *v1.PersistentVolume) []string {
	if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
		return nil
	}
	var hostnames []string
	for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == v1.LabelHostname {
				hostnames = append(hostnames, expr.Values...)
			}
		}
	}
	return hostnames
}

// needsAnnotation reports whether obj still needs annotation key=value: it returns add=true when
// the annotation is missing, so the caller must add it, and false when it is already set to value.
// It fails when the annotation is set to a different value: the object then records a different
// host than the one the volume lives on, and overwriting it would silently move the pin.
func needsAnnotation(obj metav1.Object, key, value string) (add bool, err error) {
	current, ok := obj.GetAnnotations()[key]
	if !ok || current == "" {
		return true, nil
	}
	if current != value {
		return false, fmt.Errorf("%q has annotation %s=%q, but the volume resides on host %q. "+
			"Correct the annotation to match the volume's host",
			obj.GetName(), key, current, value)
	}
	return false, nil
}

// annotationPatch returns a merge patch that sets a single annotation.
func annotationPatch(key, value string) ([]byte, error) {
	return json.Marshal(map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": map[string]string{key: value},
		},
	})
}

// ensureHostLocalPinOnPV adds the host pin annotation to a host-local PV that already exists, for
// example one created before the pin was introduced.
func ensureHostLocalPinOnPV(ctx context.Context, k8sclient clientset.Interface, pv *v1.PersistentVolume,
	hostMoID string) (*v1.PersistentVolume, error) {
	log := logger.GetLogger(ctx)
	add, err := needsAnnotation(pv, common.AnnPodVMHostPinned, hostMoID)
	if err != nil || !add {
		return pv, err
	}
	patchBytes, err := annotationPatch(common.AnnPodVMHostPinned, hostMoID)
	if err != nil {
		return pv, err
	}
	patched, err := k8sclient.CoreV1().PersistentVolumes().Patch(ctx, pv.Name, types.MergePatchType,
		patchBytes, metav1.PatchOptions{})
	if err != nil {
		return pv, fmt.Errorf("failed to add annotation %s to PV %s: %w", common.AnnPodVMHostPinned, pv.Name, err)
	}
	log.Infof("Added annotation %s=%s to existing PV %s", common.AnnPodVMHostPinned, hostMoID, pv.Name)
	return patched, nil
}

// buildNodeAffinityFromSegments builds a PV VolumeNodeAffinity from topology segments.
// Each segment contributes one NodeSelectorTerm whose match expressions require every
// segment key to equal its value (In operator).
func buildNodeAffinityFromSegments(segments []map[string]string) *v1.VolumeNodeAffinity {
	if len(segments) == 0 {
		return nil
	}
	var terms []v1.NodeSelectorTerm
	for _, segment := range segments {
		expressions := make([]v1.NodeSelectorRequirement, 0, len(segment))
		for key, value := range segment {
			expressions = append(expressions, v1.NodeSelectorRequirement{
				Key:      key,
				Operator: v1.NodeSelectorOpIn,
				Values:   []string{value},
			})
		}
		terms = append(terms, v1.NodeSelectorTerm{MatchExpressions: expressions})
	}
	return &v1.VolumeNodeAffinity{
		Required: &v1.NodeSelector{
			NodeSelectorTerms: terms,
		},
	}
}

// clearKeepAfterDeleteVmIfNonRemovable clears the keepAfterDeleteVm control flag
// on the just-registered FCD when the PVC was created by VM Operator with a
// VirtualMachine DataSourceRef and the matching volume entry on the VM has
// removable=false. CNS automatically sets keepAfterDeleteVm on every newly
// registered FCD, which makes the disk survive deletion of the VM it is attached
// to. A non-removable disk of a VM-imported PVC should instead be deleted with
// its VM, the same as a native VM disk, so we clear the flag after registration.
// The PVC is removed at the same time, because VM Operator owns it through the
// VirtualMachine. While the flag is still set, deleting the VM preserves the FCD
// and leaves the VM home directory behind on the datastore.
//
// The clear is performed via the VSLM endpoint (UnprotectVolumeFromVMDeletion),
// which is broadly available on older vSphere as well; no FSS gate is required.
//
// Returns the (unmodified) pvc and a nil error when:
//   - pvc is nil or has no DataSourceRef,
//   - DataSourceRef does not point at vmoperator.vmware.com/VirtualMachine,
//   - the matching VM volume entry has removable=true or removable=nil (default).
//
// Returns the original pvc and a non-nil error when the VirtualMachine CR cannot be fetched or when
// the underlying VSLM clear call fails. Both cases are safe to retry on the
// next reconcile (CreateVolume and VSLM clear are both idempotent).
//
// On success after clearing keepAfterDeleteVm, returns the PVC refreshed with the
// AnnVMDeleteProtectionCleared annotation and an up-to-date resourceVersion, so callers can safely
// chain further mutations on the returned object without risking a stale-resourceVersion conflict.
func clearKeepAfterDeleteVmIfNonRemovable(ctx context.Context, c ctrlruntimeclient.Client,
	volumeManager volumes.Manager, pvc *v1.PersistentVolumeClaim, namespace,
	volumeID string) (*v1.PersistentVolumeClaim, error) {
	log := logger.GetLogger(ctx)

	if pvc == nil || pvc.Spec.DataSourceRef == nil ||
		pvc.Spec.DataSourceRef.APIGroup == nil ||
		*pvc.Spec.DataSourceRef.APIGroup != "vmoperator.vmware.com" ||
		pvc.Spec.DataSourceRef.Kind != "VirtualMachine" {
		return pvc, nil
	}

	// This marker is written only after VSLM successfully clears the flag.
	// Reuse it after retries/restarts; conditions are informational, not checkpoints.
	if pvc.Annotations[common.AnnVMDeleteProtectionCleared] == "true" {
		return pvc, nil
	}

	vm := &vmoperatortypes.VirtualMachine{}
	if err := c.Get(ctx, ctrlruntimeclient.ObjectKey{
		Namespace: namespace,
		Name:      pvc.Spec.DataSourceRef.Name,
	}, vm); err != nil {
		return pvc, fmt.Errorf("failed to get VirtualMachine %s/%s referenced by PVC DataSourceRef: %v",
			namespace, pvc.Spec.DataSourceRef.Name, err)
	}

	nonRemovable := false
	for _, vmVol := range vm.Spec.Volumes {
		if vmVol.PersistentVolumeClaim != nil &&
			vmVol.PersistentVolumeClaim.ClaimName == pvc.Name &&
			vmVol.Removable != nil && !*vmVol.Removable {
			nonRemovable = true
			break
		}
	}

	if !nonRemovable {
		return pvc, nil
	}

	log.Infof("Clearing keepAfterDeleteVm for volumeID %s (PVC %s/%s mounted as non-removable on VM %s)",
		volumeID, pvc.Namespace, pvc.Name, vm.Name)
	started := time.Now()
	err := volumeManager.UnprotectVolumeFromVMDeletion(ctx, volumeID)
	log.Infof("keepAfterDeleteVm clear attempt for volumeID %s took %s (success=%t)",
		volumeID, time.Since(started), err == nil)
	if err != nil {
		return pvc, fmt.Errorf("failed to clear keepAfterDeleteVm for volumeID %s: %w", volumeID, err)
	}

	// Set annotation to indicate keepAfterDeleteVm has been cleared.
	// This prevents redundant VSLM calls on syncer restarts or informer resyncs.
	// Patch (instead of Update) so this write can't 409 on the resourceVersion, and the response is
	// decoded back into pvcCopy, refreshing it, so the caller can safely reuse the returned object.
	original := pvc.DeepCopy()
	pvcCopy := pvc.DeepCopy()
	if pvcCopy.Annotations == nil {
		pvcCopy.Annotations = make(map[string]string)
	}
	pvcCopy.Annotations[common.AnnVMDeleteProtectionCleared] = "true"
	if err := c.Patch(ctx, pvcCopy, ctrlruntimeclient.MergeFrom(original)); err != nil {
		return pvc, fmt.Errorf("%w: failed to set %s annotation on PVC %s/%s: %w",
			errPersistVMDeleteProtection, common.AnnVMDeleteProtectionCleared, pvc.Namespace, pvc.Name, err)
	}
	log.Infof("Set %s annotation on PVC %s/%s",
		common.AnnVMDeleteProtectionCleared, pvc.Namespace, pvc.Name)
	return pvcCopy, nil
}

// normalizedVolumeID returns CnsRegisterVolume.Spec.VolumeID in the canonical
// form CNS uses: a lowercase, trimmed UUID. The CRD accepts upper-case hex, but
// CNS returns lowercase IDs and the PV name derived from the ID must be a valid
// lowercase Kubernetes name, so every use of the typed ID goes through here.
func normalizedVolumeID(instance *cnsregistervolumev1alpha1.CnsRegisterVolume) string {
	return strings.ToLower(strings.TrimSpace(instance.Spec.VolumeID))
}

// cnsVolumeID returns CnsRegisterVolume.Spec.VolumeID, trimmed but otherwise as
// the user wrote it, for requests sent to CNS. A CNS that predates
// case-insensitive volume IDs matches IDs exactly, so the spelling it is sent
// must stay the one the user supplied; a current CNS accepts any spelling and
// answers in lower case. Use normalizedVolumeID for everything local: the PV
// name, CR names, labels, locks and comparisons.
func cnsVolumeID(instance *cnsregistervolumev1alpha1.CnsRegisterVolume) string {
	return strings.TrimSpace(instance.Spec.VolumeID)
}

// scParamStoragePolicyID is the StorageClass parameter key under which Supervisor
// storage classes carry the vSphere storage policy ID directly (as opposed to a
// policy name requiring PBM resolution, which is the vanilla/guest-cluster convention).
const scParamStoragePolicyID = "storagePolicyID"

// getStoragePolicyIDForStorageClass fetches the named StorageClass and returns the vSphere
// storage policy ID carried in its storagePolicyID parameter.
//
// It also rejects a WaitForFirstConsumer StorageClass (e.g. the "-latebinding" companion wcpsvc
// creates alongside every Immediate StorageClass for the same storagePolicyID): that binding mode
// exists to delay dynamic provisioning until a consuming pod is scheduled, which has no meaning
// for CnsRegisterVolume's static registration of an already-provisioned volume. All of this
// function's callers -- the early instance.Spec.StorageClassName validation in Reconcile, the CNS
// create-spec profile lookup, and the PVC-trust tier of resolveStorageClassNameForRegistration --
// resolve the StorageClass to use for a CnsRegisterVolume, so the same rule applies uniformly
// regardless of whether the name came from the CR, the PVC, or (for the ambiguous
// policy-ID-only case) getK8sStorageClassNameWithImmediateBindingModeForPolicy's own filter.
func getStoragePolicyIDForStorageClass(ctx context.Context, k8sClient clientset.Interface,
	scName string) (string, error) {
	sc, err := k8sClient.StorageV1().StorageClasses().Get(ctx, scName, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to fetch StorageClass %q: %w", scName, err)
	}
	if sc.VolumeBindingMode != nil && *sc.VolumeBindingMode == storagev1.VolumeBindingWaitForFirstConsumer {
		return "", fmt.Errorf("StorageClass %q uses WaitForFirstConsumer binding, which is not valid "+
			"for CnsRegisterVolume; use the corresponding Immediate-binding StorageClass instead", scName)
	}
	policyID := common.GetStoragePolicyIDFromParams(sc.Parameters)
	if policyID == "" {
		return "", fmt.Errorf("StorageClass %q has no %s parameter", scName, scParamStoragePolicyID)
	}
	return policyID, nil
}

// constructCreateSpecForInstance creates CNS CreateVolume spec.
func constructCreateSpecForInstance(ctx context.Context, r *ReconcileCnsRegisterVolume,
	instance *cnsregistervolumev1alpha1.CnsRegisterVolume,
	host commontypes.FQDN, useSupervisorId bool) (*cnstypes.CnsVolumeCreateSpec, error) {
	var volumeName string
	if normalizedVolumeID(instance) != "" {
		volumeName = staticPvNamePrefix + normalizedVolumeID(instance)
	} else {
		// Derive the name from the CR UID rather than a fresh random one.
		//
		// The name is the only handle on a volume whose CreateVolume task has
		// been lost -- a crash between submitting the task and recording its
		// ID, or a task that aged out of vCenter. With a random name per
		// attempt, two attempts for the same CR are unrelatable, so a volume
		// created by the first attempt can never be found by the second and
		// would leak. Keying on the CR UID makes every attempt for one CR use
		// the same name, so the volume can be looked up and reused or cleaned
		// up. The UID also keeps the name unique across a delete and recreate
		// of the same CR name.
		if instance.UID != "" {
			volumeName = staticPvNamePrefix + string(instance.UID)
		} else {
			// No UID should not happen for a CR read from the API server, but
			// fall back rather than emit a name that collides across CRs.
			id, _ := uuid.NewUUID()
			volumeName = staticPvNamePrefix + id.String()
		}
	}
	var clusterIDForVolumeMetadata string
	if useSupervisorId {
		clusterIDForVolumeMetadata = r.configInfo.GetCfg().Global.SupervisorID
	} else {
		clusterIDForVolumeMetadata = r.configInfo.GetCfg().Global.ClusterID
	}
	vcConfig := r.configInfo.GetCfg().VirtualCenter[host]
	containerCluster := vsphere.GetContainerCluster(clusterIDForVolumeMetadata,
		vcConfig.User,
		cnstypes.CnsClusterFlavorWorkload, r.configInfo.GetCfg().Global.ClusterDistribution)
	createSpec := &cnstypes.CnsVolumeCreateSpec{
		Name:       volumeName,
		VolumeType: common.BlockVolumeType,
		Metadata: cnstypes.CnsVolumeMetadata{
			ContainerCluster: containerCluster,
		},
	}
	if normalizedVolumeID(instance) != "" && instance.Spec.DiskURLPath != "" &&
		isVSphereDPLPModernAppEnabled {
		// Both fields supplied and VSphereDPLPModernApp WCP capability is active:
		// CNS locates the VMDK by URL and stamps the provided UUID onto it
		// (VKSRegisterVolume restore path — ss-metadata-manager supplies both fields).
		// Guard is required: older vCenters do not support this combination and would
		// return an error.
		createSpec.VolumeId = &cnstypes.CnsVolumeId{Id: cnsVolumeID(instance)}
		createSpec.BackingObjectDetails = &cnstypes.CnsBlockBackingDetails{
			BackingDiskUrlPath: instance.Spec.DiskURLPath,
		}
	} else if normalizedVolumeID(instance) != "" {
		createSpec.BackingObjectDetails = &cnstypes.CnsBlockBackingDetails{
			BackingDiskId: cnsVolumeID(instance),
		}
	} else if instance.Spec.DiskURLPath != "" {
		createSpec.BackingObjectDetails = &cnstypes.CnsBlockBackingDetails{
			BackingDiskUrlPath: instance.Spec.DiskURLPath,
		}
	}

	createSpec.VolumeType = common.BlockVolumeType

	if instance.Spec.StorageClassName != "" {
		policyID, err := getStoragePolicyIDForStorageClass(ctx, r.k8sclient, instance.Spec.StorageClassName)
		if err != nil {
			return nil, err
		}
		createSpec.Profile = []vimtypes.BaseVirtualMachineProfileSpec{
			&vimtypes.VirtualMachineDefinedProfileSpec{ProfileId: policyID},
		}
	}

	return createSpec, nil
}

// isStoragePolicyAssignedToNamespace checks whether the storage policy identified by storagePolicyID,
// as consumed through the k8s StorageClass scName, has quota assigned in namespace: via a ResourceQuota
// entry for vanilla/non-stretched supervisors, or a StoragePolicyQuota CR when Pod VM on stretched
// supervisor is enabled.
func isStoragePolicyAssignedToNamespace(ctx context.Context, k8sClient clientset.Interface,
	client ctrlruntimeclient.Client, storagePolicyID, scName, namespace string,
	isPodVMOnStretchedSupervisorEnabled bool) (bool, error) {
	log := logger.GetLogger(ctx)
	if scName == "" {
		return false, nil
	}

	if !isPodVMOnStretchedSupervisorEnabled {
		/*
			Resource Quotas
				Name:                                                                   <namespace>-storagequota
				Resource                                                                Used  Hard
				--------                                                                ---   ---
				<storage-class-name>.storageclass.storage.k8s.io/requests.storage  		0     5Gi
		*/
		quotaList, err := k8sClient.CoreV1().ResourceQuotas(namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return false, logger.LogNewErrorf(log, "Failed to get resource quotas in namespace %s: %v", namespace, err)
		}
		for _, quota := range quotaList.Items {
			// Looping over each named resource in the storage quota to check if
			// it matches the storage class.
			for resource := range quota.Spec.Hard {
				if scName+scResourceNameSuffix == resource.String() {
					log.Debugf("Found k8s storage class: %s with storagePolicyId: %s and "+
						"the policy is assigned to namespace: %s", scName, storagePolicyID, namespace)
					return true, nil
				}
			}
		}
		return false, nil
	}

	storagePolicyQuotaList := &cnsstoragepolicyquotasv1alpha3.StoragePolicyQuotaList{}
	if err := client.List(ctx, storagePolicyQuotaList, &ctrlruntimeclient.ListOptions{
		Namespace: namespace,
	}); err != nil {
		return false, logger.LogNewErrorf(log, "Failed to list StoragePolicyQuota resources in namespace %s: %v",
			namespace, err)
	}
	log.Debugf("Fetch storagePolicyQuotaList: %+v  in namespace %s", storagePolicyQuotaList, namespace)
	for _, storagePolicyQuota := range storagePolicyQuotaList.Items {
		if storagePolicyQuota.Spec.StoragePolicyId != storagePolicyID {
			continue
		}
		log.Debugf("Found storagePlicyQuota CR with matching storagePolicyId:%s in namespaces:%s",
			storagePolicyID, namespace)
		// NOTE: Below code expects StoragePolicyQuota CR status will be populated with all fields with zero values from the
		// start (to be taken care by quota controller), otherwise this code will always return error.
		for _, quota := range storagePolicyQuota.Status.SCLevelQuotaStatuses {
			if quota.StorageClassName == scName {
				log.Debugf("Found k8s storage class: %s with storagePolicyId: %s and "+
					"the policy is assigned to namespace: %s", scName, storagePolicyID, namespace)
				return true, nil
			}
		}
	}
	return false, nil
}

// getK8sStorageClassNameWithImmediateBindingModeForPolicy gets the storage class name in K8S mapping the vsphere
// storagepolicy id. The policy must also be assigned to the passed namespace.
//
// A storagePolicyID is not guaranteed to map to a single StorageClass: e.g. renaming a storage
// policy in vCenter can leave an old and a new StorageClass both pointing at the same policy ID
// (see the sgc1-raid-1 / sgc1-raid-1-mirroring-0 case). This function collects every
// Immediate-binding candidate and narrows to the ones whose policy is actually assigned to the
// namespace. Callers of this function have no way to state which StorageClass name they actually
// want (that preference, if any, is expected to already have been honored via
// instance.Spec.StorageClassName or the PVC's own StorageClassName before falling back to this
// policy-ID-based lookup -- see resolveStorageClassNameForRegistration), so when more than one
// candidate remains, this picks the lexicographically smallest name for a stable, reproducible
// result and logs a warning rather than failing the registration outright.
func getK8sStorageClassNameWithImmediateBindingModeForPolicy(ctx context.Context, k8sClient clientset.Interface,
	client ctrlruntimeclient.Client, storagePolicyID string, namespace string,
	isPodVMOnStretchedSupervisorEnabled bool) (string, error) {
	log := logger.GetLogger(ctx)
	scList, err := k8sClient.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", logger.LogNewErrorf(log, "Failed to get Storageclasses from API server. Error: %+v", err)
	}

	var candidates []string
	for _, sc := range scList.Items {
		if sc.VolumeBindingMode != nil && *sc.VolumeBindingMode == storagev1.VolumeBindingWaitForFirstConsumer {
			continue
		}
		for paramName, val := range sc.Parameters {
			if strings.ToLower(paramName) == common.AttributeStoragePolicyID && val == storagePolicyID {
				candidates = append(candidates, sc.Name)
				break
			}
		}
	}

	var assignedCandidates []string
	for _, scName := range candidates {
		assigned, err := isStoragePolicyAssignedToNamespace(ctx, k8sClient, client, storagePolicyID, scName,
			namespace, isPodVMOnStretchedSupervisorEnabled)
		if err != nil {
			return "", err
		}
		if assigned {
			assignedCandidates = append(assignedCandidates, scName)
		}
	}

	switch len(assignedCandidates) {
	case 0:
		return "", logger.LogNewErrorf(log, "Failed to find matching K8s Storageclass. "+
			"Either storagepolicyId: %s doesn't match any storage class, or the policy is not assigned to namespace: %s",
			storagePolicyID, namespace)
	case 1:
		return assignedCandidates[0], nil
	default:
		sort.Strings(assignedCandidates)
		log.Warnf("storagepolicyId: %s maps to multiple StorageClasses assigned to namespace %s: %v. "+
			"Picking %q deterministically; set spec.storageClassName on the CnsRegisterVolume or on the "+
			"PVC to choose a specific one.", storagePolicyID, namespace, assignedCandidates, assignedCandidates[0])
		return assignedCandidates[0], nil
	}
}

// resolveStorageClassNameForRegistration determines which K8s StorageClass name should be used
// for the volume being registered, in order of preference:
//
//  1. instance.Spec.StorageClassName, if set. The caller (Reconcile) has already verified this is
//     assigned to the namespace before any CNS volume was created, so it's trusted as-is here.
//  2. The existing PVC's own declared StorageClassName, if the PVC already exists and specifies
//     one. This is the ground truth of what the caller (e.g. VM Operator) actually asked for, and
//     is preferred over independently re-deriving a name from the volume's storage policy ID --
//     which is ambiguous whenever more than one StorageClass shares the same storagePolicyID. The
//     PVC's choice is still validated here: its StorageClass must map to the volume's actual
//     storage policy, and must be assigned to the namespace.
//  3. Otherwise, derive the name from the volume's storage policy ID via
//     getK8sStorageClassNameWithImmediateBindingModeForPolicy.
func resolveStorageClassNameForRegistration(ctx context.Context, k8sClient clientset.Interface,
	client ctrlruntimeclient.Client, instance *cnsregistervolumev1alpha1.CnsRegisterVolume,
	pvc *v1.PersistentVolumeClaim, volumeStoragePolicyID, namespace string,
	isPodVMOnStretchedSupervisorEnabled bool) (string, error) {
	if instance.Spec.StorageClassName != "" {
		return instance.Spec.StorageClassName, nil
	}

	if pvc != nil && pvc.Spec.StorageClassName != nil && *pvc.Spec.StorageClassName != "" {
		candidate := *pvc.Spec.StorageClassName

		policyID, err := getStoragePolicyIDForStorageClass(ctx, k8sClient, candidate)
		if err != nil {
			return "", fmt.Errorf("failed to resolve storage policy for PVC %s's StorageClass %q: %w",
				pvc.Name, candidate, err)
		}
		if policyID != volumeStoragePolicyID {
			return "", fmt.Errorf("PVC %s has storage class %q (storage policy %q), but volume maps to "+
				"storage policy %q", pvc.Name, candidate, policyID, volumeStoragePolicyID)
		}

		assigned, err := isStoragePolicyAssignedToNamespace(ctx, k8sClient, client, policyID, candidate,
			namespace, isPodVMOnStretchedSupervisorEnabled)
		if err != nil {
			return "", fmt.Errorf("failed to verify StorageClass %q is assigned to namespace %q: %w",
				candidate, namespace, err)
		}
		if !assigned {
			return "", fmt.Errorf("PVC %s's storage class %q is not assigned to namespace %q",
				pvc.Name, candidate, namespace)
		}
		return candidate, nil
	}

	return getK8sStorageClassNameWithImmediateBindingModeForPolicy(ctx, k8sClient, client,
		volumeStoragePolicyID, namespace, isPodVMOnStretchedSupervisorEnabled)
}

// getPersistentVolumeSpec creates a PV spec for the given params. Caller supplies capacity
// (e.g. from PVC request for DataSourceRef, or from backend capacity).
func getPersistentVolumeSpec(volumeName string, volumeID string, capacity resource.Quantity,
	accessMode v1.PersistentVolumeAccessMode, volumeMode v1.PersistentVolumeMode, scName string,
	claimRef *v1.ObjectReference, crNamespace string, crName string) *v1.PersistentVolume {
	// Add labels for PV identification and direct lookup
	labels := make(map[string]string)
	labels[labelCnsRegisterVolumeCreatedBy] = labelCnsRegisterVolumeCreatedByValue
	labels[labelCnsRegisterVolumeCRNamespace] = crNamespace
	labels[labelCnsRegisterVolumeCRName] = crName

	pv := &v1.PersistentVolume{
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			Name:   volumeName,
			Labels: labels,
		},
		Spec: v1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: v1.PersistentVolumeReclaimDelete,
			Capacity: v1.ResourceList{
				v1.ResourceName(v1.ResourceStorage): capacity,
			},
			PersistentVolumeSource: v1.PersistentVolumeSource{
				CSI: &v1.CSIPersistentVolumeSource{
					Driver:       cnsoperatortypes.VSphereCSIDriverName,
					VolumeHandle: volumeID,
					ReadOnly:     false,
				},
			},
			AccessModes: []v1.PersistentVolumeAccessMode{
				accessMode,
			},
			ClaimRef:         claimRef,
			StorageClassName: scName,
		},
		Status: v1.PersistentVolumeStatus{},
	}

	// Set volumeMode if specified or default to Filesystem
	if volumeMode == "" {
		// For both RWO and RWX volumes, default volumeMode is Filesystem.
		volumeMode = v1.PersistentVolumeFilesystem
	}
	pv.Spec.VolumeMode = &volumeMode

	// FStype should be set only when volumeMode for PVC is FileSystem.
	if *pv.Spec.VolumeMode == v1.PersistentVolumeFilesystem {
		pv.Spec.PersistentVolumeSource.CSI.FSType = "ext4"
	}

	annotations := make(map[string]string)
	annotations["pv.kubernetes.io/provisioned-by"] = cnsoperatortypes.VSphereCSIDriverName
	pv.Annotations = annotations
	return pv
}

// getPersistentVolumeClaimSpec return the PersistentVolumeClaim spec with
// specified storage class.
func getPersistentVolumeClaimSpec(ctx context.Context, name string, namespace string, capacity int64,
	storageClassName string, accessMode v1.PersistentVolumeAccessMode, volumeMode v1.PersistentVolumeMode,
	pvName string,
	datastoreAccessibleTopology []map[string]string,
	instance *cnsregistervolumev1alpha1.CnsRegisterVolume) (*v1.PersistentVolumeClaim, error) {

	log := logger.GetLogger(ctx)
	capacityInMb := strconv.FormatInt(capacity, 10) + "Mi"

	var (
		segmentsArray []string
		pvcLabels     = make(map[string]string)
		annotations   = make(map[string]string)
	)
	if datastoreAccessibleTopology != nil {
		for _, topologyTerm := range datastoreAccessibleTopology {
			jsonSegment, err := json.Marshal(topologyTerm)
			if err != nil {
				return nil, logger.LogNewErrorf(log,
					"failed to marshal topology segment: %+v to json. Error: %+v", topologyTerm, err)
			}
			segmentsArray = append(segmentsArray, string(jsonSegment))
		}
		annotations[common.AnnVolumeAccessibleTopology] = "[" + strings.Join(segmentsArray, ",") + "]"
	}

	// Check if storage policy reservation related FSS is enabled
	if commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, common.WCPMobilityNonDisruptiveImport) {
		// Check if both labelVirtualMachineName and labelStoragePolicyReservationName are on CnsRegisterVolume CR.
		// If both are present, add both to PVC
		if vmName, vmOk := instance.Labels[cnsoperatortypes.LabelVirtualMachineName]; vmOk && vmName != "" {
			if spName, spOk := instance.Labels[cnsoperatortypes.LabelStoragePolicyReservationName]; spOk && spName != "" {
				pvcLabels[cnsoperatortypes.LabelVirtualMachineName] = vmName
				pvcLabels[cnsoperatortypes.LabelStoragePolicyReservationName] = spName
			}
		}
	}

	claim := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Labels:      pvcLabels,
			Annotations: annotations,
		},
		Spec: v1.PersistentVolumeClaimSpec{
			AccessModes: []v1.PersistentVolumeAccessMode{
				accessMode,
			},
			Resources: v1.VolumeResourceRequirements{
				Requests: v1.ResourceList{
					v1.ResourceName(v1.ResourceStorage): resource.MustParse(capacityInMb),
				},
			},
			StorageClassName: &storageClassName,
			VolumeName:       pvName,
		},
	}

	if isSharedDiskEnabled {
		claim.Spec.VolumeMode = &volumeMode
	}

	if instance.Spec.BackingType != "" {
		annotations[common.AnnKeyBackingDiskType] = instance.Spec.BackingType
	}
	return claim, nil
}

// setBackingDiskAnnotation checks if the backing disk annotation on the PVC matches
// the backing disk type mentioned on CnsRegisterVolume instance.
func setBackingDiskAnnotation(ctx context.Context, k8sClient clientset.Interface,
	instance *cnsregistervolumev1alpha1.CnsRegisterVolume,
	pvc *v1.PersistentVolumeClaim) (*v1.PersistentVolumeClaim, error) {
	log := logger.GetLogger(ctx)
	log.Infof("Checking BackingType for PVC %s.", pvc.Name)

	if instance.Spec.BackingType == "" {
		log.Infof("BackingType on instance %s is empty.", instance.Name)
		return pvc, nil
	}

	if pvc.Annotations == nil {
		pvc.Annotations = make(map[string]string)
	}

	backingDiskType, backingDiskAnnExists := pvc.Annotations[common.AnnKeyBackingDiskType]
	if backingDiskAnnExists {
		if backingDiskType == instance.Spec.BackingType {
			log.Infof("BackingType for PVC %s is up to date. Skip updating.", pvc.Name)
			return pvc, nil
		}
	}

	log.Infof("Updating BackingType for PVC %s to %s",
		pvc.Name, instance.Spec.BackingType)

	currentPvcAnnotations := pvc.Annotations

	patchAnnotations := make(map[string]interface{})
	for k, v := range currentPvcAnnotations {
		patchAnnotations[k] = v
	}

	backingDiskTypeOnSpec := instance.Spec.BackingType
	patchAnnotations[common.AnnKeyBackingDiskType] = backingDiskTypeOnSpec

	// Build patch structure
	patch := map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": patchAnnotations,
		},
	}
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		log.Errorf("failed to marshal with annotations for PVC %s. Err: %s", pvc.Name, err)
		return pvc, fmt.Errorf("failed to marshal patch: %v", err)
	}

	log.Infof("Patching PVC %s with updated annotation", pvc.Name)

	// Apply the patch
	updatedpvc, err := k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(
		ctx,
		pvc.Name,
		types.MergePatchType,
		patchBytes,
		metav1.PatchOptions{},
	)
	if err != nil {
		log.Errorf("failed to patch PVC %s with annotations. Err: %s", pvc.Name, err)
		return pvc, fmt.Errorf("failed to patch PVC %s: %v", pvc.Name, err)
	}

	return updatedpvc, nil
}
