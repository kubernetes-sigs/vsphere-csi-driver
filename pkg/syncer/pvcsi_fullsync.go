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

package syncer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	snapv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	snapshotterClientSet "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	restclient "k8s.io/client-go/rest"
	ccV1beta2 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"

	cnsvolumemetadatav1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumemetadata/v1alpha1"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

var (
	cnsconfigGetSupervisorNamespace = cnsconfig.GetSupervisorNamespace
	k8sNewClient                    = k8s.NewClient
	timeoutAddNodeAffinityOnPVs     = 300 * time.Second
)

// PvcsiFullSync reconciles PV/PVC/Pod metadata on the guest cluster with
// cnsvolumemetadata objects on the supervisor cluster for the guest cluster.
func PvcsiFullSync(ctx context.Context, metadataSyncer *metadataSyncInformer) error {
	log := logger.GetLogger(ctx)
	log.Infof("FullSync: Start")
	var err error
	fullSyncStartTime := time.Now()
	defer func() {
		fullSyncStatus := prometheus.PrometheusPassStatus
		if err != nil {
			fullSyncStatus = prometheus.PrometheusFailStatus
		}
		prometheus.FullSyncOpsHistVec.WithLabelValues(fullSyncStatus).Observe(
			(time.Since(fullSyncStartTime)).Seconds())
	}()
	// Runs after the passes below on every return, including the early ones when the Supervisor cannot be
	// reached: guest NFS volumes do not depend on the Supervisor.
	defer syncGuestNFSVolumeHealth(ctx, metadataSyncer)

	isWorkloadDomainIsolationEnabledInPVCSI := metadataSyncer.coCommonInterface.IsFSSEnabled(
		ctx, common.WorkloadDomainIsolationFSS)
	if isWorkloadDomainIsolationEnabledInPVCSI {
		go AddNodeAffinityRulesOnPV(ctx, metadataSyncer)
	}
	// guestCnsVolumeMetadataList is an in-memory list of cnsvolumemetadata
	// objects that represents PV/PVC/Pod objects in the guest cluster API server.
	// These objects are compared to actual objects on the supervisor
	// cluster to make reconciliation decisions.
	guestCnsVolumeMetadataList := cnsvolumemetadatav1alpha1.CnsVolumeMetadataList{}

	// Get the supervisor namespace in which the guest cluster is deployed.
	supervisorNamespace, err := cnsconfig.GetSupervisorNamespace(ctx)
	if err != nil {
		log.Errorf("FullSync: could not get supervisor namespace in which guest cluster was deployed. Err: %v", err)
		return err
	}

	// Populate guestCnsVolumeMetadataList with cnsvolumemetadata objects created
	// from the guest cluster.
	err = createCnsVolumeMetadataList(ctx, metadataSyncer, supervisorNamespace, &guestCnsVolumeMetadataList)
	if err != nil {
		log.Errorf("FullSync: Failed to create CnsVolumeMetadataList from guest cluster. Err: %v", err)
		return err
	}

	// Get list of cnsvolumemetadata objects that exist in the given supervisor
	// cluster namespace.
	supervisorNamespaceList := &cnsvolumemetadatav1alpha1.CnsVolumeMetadataList{}
	err = metadataSyncer.cnsOperatorClient.List(ctx, supervisorNamespaceList, client.InNamespace(supervisorNamespace))
	if err != nil {
		log.Warnf("FullSync: Failed to get CnsVolumeMetadatas from supervisor cluster. Err: %v", err)
		return err
	}
	// cleanup remaining duplicate cnsvolumemetadata post migration from legacy to non-legacy clusters.
	cleanUpCnsVolumeMetadata(ctx, metadataSyncer, supervisorNamespaceList)
	supervisorCnsVolumeMetadataList := cnsvolumemetadatav1alpha1.CnsVolumeMetadataList{}
	// Remove cnsvolumemetadata object from supervisorCnsVolumeMetadataList that
	// do not belong to this guest cluster.
	for _, object := range supervisorNamespaceList.Items {
		if object.Spec.GuestClusterID == metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID {
			supervisorCnsVolumeMetadataList.Items = append(supervisorCnsVolumeMetadataList.Items, object)
		}
	}

	// guestObjectsMap maintains a mapping of cnsvolumemetadata objects names to
	// their spec. Used by pvcsi full sync for quick look-up to check existence
	// in the guest cluster.
	guestObjectsMap := make(map[string]*cnsvolumemetadatav1alpha1.CnsVolumeMetadata)
	for index, object := range guestCnsVolumeMetadataList.Items {
		guestObjectsMap[object.Name] = &guestCnsVolumeMetadataList.Items[index]
	}

	// supervisorObjectsMap maintains a mapping of cnsvolumemetadata objects names
	// to their spec. Used by pvcsi full sync for quick look-up to check existence
	// in the supervisor cluster.
	supervisorObjectsMap := make(map[string]*cnsvolumemetadatav1alpha1.CnsVolumeMetadata)
	for index, object := range supervisorCnsVolumeMetadataList.Items {
		supervisorObjectsMap[object.Name] = &supervisorCnsVolumeMetadataList.Items[index]
	}

	// Identify cnsvolumemetadata objects that need to be updated or created
	// on the supervisor cluster API server.
	for _, guestObject := range guestCnsVolumeMetadataList.Items {
		if supervisorObject, exists := supervisorObjectsMap[guestObject.Name]; !exists {
			// Create objects that do not exist.
			log.Infof("FullSync: Creating CnsVolumeMetadata %v on the supervisor cluster for entity type %q",
				guestObject.Name, guestObject.Spec.EntityType)
			guestObject.Namespace = supervisorNamespace
			if err := metadataSyncer.cnsOperatorClient.Create(ctx, &guestObject); err != nil {
				log.Warnf("FullSync: Failed to create CnsVolumeMetadata %v. Err: %v", guestObject.Name, err)
			}
		} else {
			// Compare objects between the guest cluster and supervisor cluster.
			// Update the supervisor cluster API server if an object is stale.
			if guestObject.Spec.EntityType != cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePOD &&
				!compareCnsVolumeMetadatas(&guestObject.Spec, &supervisorObject.Spec) {
				log.Infof("FullSync: Patching CnsVolumeMetadata %v on the supervisor cluster", guestObject.Name)
				original := supervisorObject.DeepCopy()
				supervisorObject.Spec = guestObject.Spec
				if err := k8s.PatchObject(ctx, metadataSyncer.cnsOperatorClient, original, supervisorObject); err != nil {
					log.Warnf("FullSync: Failed to patch CnsVolumeMetadata %v. Err: %v", supervisorObject.Name, err)
				}
			}
		}
	}

	// Delete outdated cnsvolumemetadata objects present in
	// the supervisor cluster API server that shouldn't exist.
	for _, supervisorObject := range supervisorCnsVolumeMetadataList.Items {
		if _, exists := guestObjectsMap[supervisorObject.Name]; !exists {
			log.Infof("FullSync: Deleting CnsVolumeMetadata %v on the supervisor cluster for entity type %q",
				supervisorObject.Name, supervisorObject.Spec.EntityType)
			if err := metadataSyncer.cnsOperatorClient.Delete(ctx, &supervisorObject); err != nil {
				log.Warnf("FullSync: Failed to delete CnsVolumeMetadata %v. Err: %v", supervisorObject.Name, err)
			}
		}
	}

	// Set csi.vsphere-volume labels and CNS finalizer(if SVPVCSnapshotProtectionFinalizer FSS enabled)
	// on the Supervisor PVC, which is requested from TKC Cluster
	err = setGuestClusterDetailsOnSupervisorPVC(ctx, metadataSyncer, supervisorNamespace)
	if err != nil {
		log.Warnf("FullSync: Failed to set Guest Cluster data on SupervisorPVC. Err: %v", err)
	}
	// Set csi.vsphere-volume label and CNS finalizer (SVPVCSnapshotProtectionFinalizer FSS) on the
	// Supervisor VolumeSnapshot which is requested from the TKC Cluster.
	// The finalizer is added only if the supervisor removes it on guest cluster deletion.
	if metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.SVPVCSnapshotProtectionFinalizer) {
		err = setGuestClusterDetailsOnSupervisorSnapshot(ctx, metadataSyncer, supervisorNamespace,
			commonco.IsSVPVCSnapshotFinalizerAddEnabled(ctx, metadataSyncer.coCommonInterface))
		if err != nil {
			log.Warnf("FullSync: Failed to set Guest Cluster label/finalizer on SupervisorSnapshot. Err: %v", err)
		}
	}
	// Reconcile (add and remove) the guest-cluster-snapshot annotation on the Supervisor
	// VolumeSnapshot requested from the TKC Cluster (ImprovedVolumeVisibility FSS).
	if metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.ImprovedVolumeVisibility) {
		err = syncSupervisorSnapshotAnnotations(ctx, metadataSyncer, supervisorNamespace)
		if err != nil {
			log.Warnf("FullSync: Failed to reconcile guest-cluster-snapshot annotation on SupervisorSnapshot. Err: %v", err)
		}
	}
	// Add change-id annotation on guest cluster VolumeSnapshots from corresponding supervisor VolumeSnapshots,
	// if it is not present yet and CSI_Backup_API FSS is enabled.
	if metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.CSI_Backup_API_FSS) {
		err = setChangeIDAnnotationOnGuestClusterSnapshot(ctx, metadataSyncer, supervisorNamespace)
		if err != nil {
			log.Warnf("FullSync: Failed to set change-id annotation on guest cluster snapshot. Err: %v", err)
		}

		// Mirror the cns.vmware.com/cbt-active label from each Supervisor PVC onto the
		// corresponding guest cluster PVC, keeping CBT visibility in sync across both clusters.
		if err1 := syncGuestPvcCBTLabel(ctx, metadataSyncer, supervisorNamespace); err1 != nil {
			log.Warnf("FullSync: Failed to mirror CBT label to guest PVCs. Err: %v", err1)
		}
	}
	log.Infof("FullSync: End")
	return nil
}

// isNonLegacyClusterOwner reports whether the owner reference points at a Cluster API
// Cluster object, which marks the CnsVolumeMetadata as belonging to a non-legacy guest
// cluster. It compares the API group only, so it holds for every served version of the
// cluster.x-k8s.io group (v1beta1, v1beta2 and later). Legacy guest clusters are owned by a
// TanzuKubernetesCluster in the run.tanzu.vmware.com group instead, so they do not match.
func isNonLegacyClusterOwner(ownerRef metav1.OwnerReference) bool {
	return schema.FromAPIVersionAndKind(ownerRef.APIVersion, ownerRef.Kind).Group == ccV1beta2.GroupVersion.Group
}

// cnsVolumeMetadataEntityKey identifies the guest cluster entity a CnsVolumeMetadata
// describes, and is used to detect duplicates left behind by the legacy to non-legacy
// migration. EntityType is part of the key so that a PVC and a Pod sharing a name in one
// namespace are not mistaken for duplicates of each other, and the fields are separated so
// that different field values cannot concatenate into the same key.
func cnsVolumeMetadataEntityKey(spec cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec) string {
	return string(spec.EntityType) + "/" + spec.EntityName + "/" + spec.Namespace
}

// belongsToThisGuestCluster reports whether the CnsVolumeMetadata was created by this guest
// cluster. The guest cluster ID changes when a cluster moves from a legacy release to a
// ClusterClass based one (the TanzuKubernetesCluster UID becomes the Cluster UID), so the
// leftovers of the legacy release carry the old ID and cannot be recognised by ID alone.
// The cluster name does not change, and the owner reference of a leftover names the legacy
// TanzuKubernetesCluster, which has the same name as the migrated Cluster. Cluster names are
// unique within a supervisor namespace, so another guest cluster never matches.
func belongsToThisGuestCluster(cvm *cnsvolumemetadatav1alpha1.CnsVolumeMetadata,
	guestClusterID, guestClusterName string) bool {
	if cvm.Spec.GuestClusterID == guestClusterID {
		return true
	}
	if guestClusterName == "" {
		return false
	}
	for _, ownerRef := range cvm.OwnerReferences {
		if ownerRef.Name == guestClusterName {
			return true
		}
	}
	return false
}

// cleanUpCnsVolumeMetadata deletes the cnsvolumemetadata created on legacy kubernetes releases,
// which are left unused as customer have migrated to non-legacy kubernetes releases.
// Only CRs belonging to this guest cluster are considered: the supervisor namespace can host
// several guest clusters, and entity names are only unique within a guest cluster, so
// counting duplicates across clusters would delete another cluster's live metadata.
func cleanUpCnsVolumeMetadata(ctx context.Context, metadataSyncer *metadataSyncInformer,
	cnsVolumeMetadataList *cnsvolumemetadatav1alpha1.CnsVolumeMetadataList) {
	log := logger.GetLogger(ctx)
	log.Info("cleanUpCnsVolumeMetadata: deleting the CnsVolumeMetadata CRs " +
		"created on legacy vsphere kubernetes releases")
	guestClusterID := metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID
	guestClusterName := metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterName
	toDeleteCnsVolumeMetadataList := cnsvolumemetadatav1alpha1.CnsVolumeMetadataList{}
	cnsVolMetadataMap := make(map[string]int)
	for i := range cnsVolumeMetadataList.Items {
		object := cnsVolumeMetadataList.Items[i]
		if !belongsToThisGuestCluster(&object, guestClusterID, guestClusterName) {
			continue
		}
		cnsVolMetadataMap[cnsVolumeMetadataEntityKey(object.Spec)]++
		for _, ownerRef := range object.ObjectMeta.OwnerReferences {
			if !isNonLegacyClusterOwner(ownerRef) {
				log.Debugf("duplicate cnsvolumemetadata %s from namespace %s is marked for deletion",
					object.Name, object.Namespace)
				toDeleteCnsVolumeMetadataList.Items = append(toDeleteCnsVolumeMetadataList.Items, object)
				break
			}
		}
	}
	for _, cvm := range toDeleteCnsVolumeMetadataList.Items {
		if cnsVolMetadataMap[cnsVolumeMetadataEntityKey(cvm.Spec)] > 1 {
			if err := metadataSyncer.cnsOperatorClient.Delete(ctx, &cvm); err != nil {
				log.Warnf("FullSync: Failed to delete CnsVolumeMetadata %v. Err: %v", cvm.Name, err)
			}
		}
	}
	log.Info("cleanUpCnsVolumeMetadata: cleaned up duplicate CnsVolumeMetadata CRs " +
		"created on legacy vsphere kubernetes releases")
}

// createCnsVolumeMetadataList creates cnsvolumemetadata objects from the API
// server using the input k8s client.
// All objects that can be created are added to returnList. This includes
// PERSISTENT_VOLUME, PERSISTENT_VOLUME_CLAIM and POD entity types.
func createCnsVolumeMetadataList(ctx context.Context, metadataSyncer *metadataSyncInformer,
	supervisorNamespace string, returnList *cnsvolumemetadatav1alpha1.CnsVolumeMetadataList) error {
	log := logger.GetLogger(ctx)
	log.Debugf("FullSync: Querying guest cluster API server for all PV objects.")
	pvList, err := getPVsInBoundAvailableOrReleased(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("FullSync: Failed to get PVs from guest cluster. Err: %v", err)
		return err
	}

	// Structure to map PVC names to corresponding volume handles.
	pvcToVolumeName := make(map[string]string)

	// Create cnsvolumemetadata objects for PV and PVC entity types.
	for _, pv := range pvList {
		// Guest-local NFS volumes exist only in the guest cluster: no CnsVolumeMetadata is
		// created for them (nor for the pods that use them, which are derived from pvcToVolumeName).
		if common.IsGuestNFSPersistentVolume(pv) {
			log.Debugf("FullSync: skipping guest NFS PV %q for CnsVolumeMetadata sync", pv.Name)
			continue
		}
		// Skip PVs that are backed by the new vSAN FileVolumeService on the supervisor.
		// For these PVs, the supervisor does not push CnsVolumeMetadata to CNS, so there
		// is no need to reconcile guest CnsVolumeMetadata for them either. Detection is
		// based on the storage class name; the guest cannot rely on the supervisor's
		// FVS volume-id prefix because the volume handle is opaque on this side.
		if IsVsanFileVolumeServiceEnabled && common.IsFVSStorageClassName(pv.Spec.StorageClassName) {
			log.Debugf("FullSync: skipping FVS-backed PV %q (storageClass=%q) for CnsVolumeMetadata sync",
				pv.Name, pv.Spec.StorageClassName)
			continue
		}
		var volumeNames []string
		volumeNames = append(volumeNames, pv.Spec.CSI.VolumeHandle)

		// Get the cnsvolumemetadata object for this pv and add it to the return
		// list.
		entityReference := cnsvolumemetadatav1alpha1.GetCnsOperatorEntityReference(
			pv.Spec.CSI.VolumeHandle, supervisorNamespace, cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePVC, "")
		pvObject := cnsvolumemetadatav1alpha1.CreateCnsVolumeMetadataSpec(
			volumeNames, metadataSyncer.configInfo.GetCfg().GC, string(pv.UID), pv.Name,
			cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePV, pv.Labels, "",
			[]cnsvolumemetadatav1alpha1.CnsOperatorEntityReference{entityReference})
		returnList.Items = append(returnList.Items, *pvObject)

		// Get the cnsvolumemetadata object for pvc bound to this pv and add it
		// to the return list.
		if pv.Spec.ClaimRef != nil && pv.Status.Phase == v1.VolumeBound {
			pvc, err := metadataSyncer.pvcLister.PersistentVolumeClaims(pv.Spec.ClaimRef.Namespace).Get(
				pv.Spec.ClaimRef.Name)
			if err != nil {
				log.Errorf("FullSync: Failed to get PVC %q from guest cluster. Err: %v",
					pv.Spec.ClaimRef.Name, err)
				return err
			}
			entityReference := cnsvolumemetadatav1alpha1.GetCnsOperatorEntityReference(
				pvc.Spec.VolumeName, "", cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePV,
				metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID)
			pvcObject := cnsvolumemetadatav1alpha1.CreateCnsVolumeMetadataSpec(
				volumeNames, metadataSyncer.configInfo.GetCfg().GC, string(pvc.UID), pvc.Name,
				cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePVC, pvc.GetLabels(), pvc.Namespace,
				[]cnsvolumemetadatav1alpha1.CnsOperatorEntityReference{entityReference})
			returnList.Items = append(returnList.Items, *pvcObject)
			pvcToVolumeName[pvc.Name] = pv.Spec.CSI.VolumeHandle
		}
	}

	log.Debugf("FullSync: Querying guest cluster API server for all POD objects.")
	pods, err := metadataSyncer.podLister.Pods(v1.NamespaceAll).List(labels.Everything())
	if err != nil {
		log.Errorf("FullSync: Failed to get all PODs from the guest cluster. Err: %v", err)
		return err
	}
	// Create cnsvolumemetadata objects for POD entity types.
	for _, pod := range pods {
		var entityReferences []cnsvolumemetadatav1alpha1.CnsOperatorEntityReference
		var volumeNames []string
		for _, volume := range pod.Spec.Volumes {
			if volume.VolumeSource.PersistentVolumeClaim == nil {
				continue
			}
			volumeName, ok := pvcToVolumeName[volume.VolumeSource.PersistentVolumeClaim.ClaimName]
			if !ok {
				log.Debugf("FullSync: PVC %q claimed by Pod %q is not a CSI vSphere Volume",
					volume.VolumeSource.PersistentVolumeClaim.ClaimName, pod.Name)
				continue
			}
			entityReferences = append(entityReferences,
				cnsvolumemetadatav1alpha1.GetCnsOperatorEntityReference(
					volume.VolumeSource.PersistentVolumeClaim.ClaimName, pod.Namespace,
					cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePVC,
					metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID))
			volumeNames = append(volumeNames, volumeName)
		}
		if len(volumeNames) > 0 {
			log.Debugf("Pod %q claims vsphere volumes %v", pod.Name, volumeNames)
			podObject := cnsvolumemetadatav1alpha1.CreateCnsVolumeMetadataSpec(
				volumeNames, metadataSyncer.configInfo.GetCfg().GC, string(pod.UID), pod.Name,
				cnsvolumemetadatav1alpha1.CnsOperatorEntityTypePOD, nil, pod.Namespace, entityReferences)
			returnList.Items = append(returnList.Items, *podObject)
		}
	}
	return nil
}

// AddNodeAffinityRulesOnPV update TKG PVs with node affinity rules set on associated supervisor PVC if
// node affinity rule is not set on the TKG PV
func AddNodeAffinityRulesOnPV(ctx context.Context, metadataSyncer *metadataSyncInformer) {
	log := logger.GetLogger(ctx)
	log.Info("AddNodeAffinityRulesOnPV Start.")
	pvList, err := getPVsInBoundAvailableOrReleased(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("FullSync: Failed to get PVs from guest cluster. Err: %v", err)
		return
	}
	// Guest-local NFS volumes have no Supervisor PVC.
	pvList = excludeGuestNFSPVs(pvList)

	// Get the supervisor namespace in which the guest cluster is deployed.
	supervisorNamespace, err := cnsconfigGetSupervisorNamespace(ctx)
	if err != nil {
		log.Errorf("FullSync: could not get supervisor namespace in which guest cluster was deployed. Err: %v", err)
		return
	}

	// Create the kubernetes client from config.
	k8sClient, err := k8sNewClient(ctx)
	if err != nil {
		log.Errorf("creating Kubernetes client failed. Err: %v", err)
		return
	}

	pvsWithoutSupervisorPvcTopologyAnnotation := make(map[string]*v1.PersistentVolume)
	addNodeAffinityOnPVInternal := func(pv *v1.PersistentVolume) error {
		if pv.Spec.NodeAffinity == nil {
			supervisorPVClaim, err := metadataSyncer.supervisorClient.CoreV1().
				PersistentVolumeClaims(supervisorNamespace).Get(ctx, pv.Spec.CSI.VolumeHandle, metav1.GetOptions{})
			if err != nil {
				log.Errorf("AddNodeAffinityRulesOnPV: failed to get supervisor PVC: %v "+
					"for the TKG PV %v in the supervisor namespace: %v. Err: %v",
					pv.Spec.CSI.VolumeHandle, pv.Name, supervisorNamespace, err)
				return err
			}
			// If volume accessible topology annotation is not yet available on the supervisor PVC, then add
			// this PV to the pvsWithoutSupervisorPvcTopologyAnnotation map and we will check again after some
			// time if annotation gets added.
			if supervisorPVClaim.Annotations[common.AnnVolumeAccessibleTopology] == "" {
				errstr := fmt.Sprintf("Annotation %q is not set on the PVC: %q, namespace: %q",
					common.AnnVolumeAccessibleTopology, supervisorPVClaim.Name, supervisorPVClaim.Namespace)
				log.Errorf(errstr)
				pvsWithoutSupervisorPvcTopologyAnnotation[pv.Name] = pv
				return errors.New(errstr)
			}
			accessibleTopologies, err := generateVolumeAccessibleTopologyFromPVCAnnotation(supervisorPVClaim)
			if err != nil {
				log.Errorf("failed to generate volume accessibleTopologies "+
					"from supervisor PVC: %v for csi.vsphere.volume-accessible-topology annoation: %v, "+
					"Err: %v", supervisorPVClaim.Name,
					supervisorPVClaim.Annotations[common.AnnVolumeAccessibleTopology], err)
				return err
			}
			var csiAccessibleTopology []*csi.Topology
			for _, topoSegments := range accessibleTopologies {
				// Translate the hostname key back to the VKS host key when present,
				// unconditionally: this backstop can run long after volume creation,
				// potentially after the host-local-storage-support FSS/capability was
				// toggled off, but the volume's host pinning in CNS is still real and
				// must still be reflected in the Guest PV's node affinity.
				// A HostLocalStorage + PodVM v2 volume already carries the host MoID under the
				// VKS host key, so the translation leaves it unchanged.
				volumeTopology := &csi.Topology{
					Segments: translateTopologyHostKey(topoSegments, v1.LabelHostname,
						common.GuestClusterTopologyLabelHost, true),
				}
				csiAccessibleTopology = append(csiAccessibleTopology, volumeTopology)
			}
			oldData, err := json.Marshal(pv)
			if err != nil {
				log.Errorf("failed to marshal pv: %v, Error: %v", pv, err)
				return err
			}
			newPV := pv.DeepCopy()
			newPV.Spec.NodeAffinity = GenerateVolumeNodeAffinity(csiAccessibleTopology)
			newData, err := json.Marshal(newPV)
			if err != nil {
				log.Errorf("failed to marshal updated PV with node affinity rules: %v, Error: %v", newPV, err)
				return err
			}

			patchBytes, err := strategicpatch.CreateTwoWayMergePatch(oldData, newData, pv)
			if err != nil {
				log.Errorf("error Creating two way merge patch for PV %q with error : %v", pv.Name, err)
				return err
			}
			_, err = k8sClient.CoreV1().PersistentVolumes().Patch(
				context.TODO(), pv.Name, types.StrategicMergePatchType, patchBytes, metav1.PatchOptions{})
			if err != nil {
				log.Errorf("error patching PV %q error : %v", pv.Name, err)
				return err
			}
			log.Infof("patched PV: %v with node affinity %v", pv.Name, newPV.Spec.NodeAffinity)
		}
		return nil
	}

	for _, pv := range pvList {
		_ = addNodeAffinityOnPVInternal(pv)
	}

	// Check if there are any PVs on which we didn't add node affinity rules yet, as topology annotation
	// was missing from associated supervisor PVC. We will iterate over all such PVs again and will check if
	// PVC annotation is added now. We will retry this until all PVs get node affinity rules added or until
	// timeout of 5 minutes is reached.
	timeoutCtx, cancel := context.WithTimeout(context.Background(), timeoutAddNodeAffinityOnPVs)
	defer cancel()
	for len(pvsWithoutSupervisorPvcTopologyAnnotation) != 0 {
		select {
		case <-timeoutCtx.Done():
			log.Infof("Timeout exceeded for adding node affinity rules on PVs. Waited 5 minutes to get " +
				"volume accessibility topology annotation added on supervisor PVCs.")
			// Make pvsWithoutSupervisorPvcTopologyAnnotation nil once timeout is hit
			// to exit from the outer for loop
			pvsWithoutSupervisorPvcTopologyAnnotation = nil
		default:
			for pvName, pv := range pvsWithoutSupervisorPvcTopologyAnnotation {
				err := addNodeAffinityOnPVInternal(pv)
				if err == nil {
					delete(pvsWithoutSupervisorPvcTopologyAnnotation, pvName)
				}
			}
			if len(pvsWithoutSupervisorPvcTopologyAnnotation) != 0 {
				// Sleep for some time before retrying
				time.Sleep(10 * time.Second)
			}
		}
	}
	log.Info("AddNodeAffinityRulesOnPV End.")
}

func GenerateVolumeNodeAffinity(accessibleTopology []*csi.Topology) *v1.VolumeNodeAffinity {
	if len(accessibleTopology) == 0 {
		return nil
	}

	var terms []v1.NodeSelectorTerm
	for _, topology := range accessibleTopology {
		if len(topology.Segments) == 0 {
			continue
		}

		var expressions []v1.NodeSelectorRequirement
		for k, v := range topology.Segments {
			expressions = append(expressions, v1.NodeSelectorRequirement{
				Key:      k,
				Operator: v1.NodeSelectorOpIn,
				Values:   []string{v},
			})
		}
		terms = append(terms, v1.NodeSelectorTerm{
			MatchExpressions: expressions,
		})
	}

	return &v1.VolumeNodeAffinity{
		Required: &v1.NodeSelector{
			NodeSelectorTerms: terms,
		},
	}
}

func setGuestClusterDetailsOnSupervisorPVC(ctx context.Context, metadataSyncer *metadataSyncInformer,
	supervisorNamespace string) error {
	log := logger.GetLogger(ctx)
	log.Debugf("FullSync: Querying guest cluster API server for all PV objects.")
	pvList, err := getPVsInBoundAvailableOrReleased(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("FullSync: Failed to get PVs from guest cluster. Err: %v", err)
		return err
	}

	// Guest-local NFS volumes have no Supervisor PVC.
	pvList = excludeGuestNFSPVs(pvList)

	// Create controller-runtime client for supervisor cluster once, outside the loop
	supervisorRestConfig := k8s.GetRestClientConfigForSupervisor(ctx,
		metadataSyncer.configInfo.GetCfg().GC.Endpoint, metadataSyncer.configInfo.GetCfg().GC.Port)
	supervisorRuntimeClient, err := client.New(supervisorRestConfig, client.Options{})
	if err != nil {
		msg := fmt.Sprintf("failed to create controller-runtime client for supervisor cluster. Error: %+v", err)
		log.Error(msg)
		return err
	}

	var verifiedLinkedClones, failedLinkedClones int
	defer func() {
		log.Infof("FullSync: verified or reconciled %d guest linked clone volumes, %d failed",
			verifiedLinkedClones, failedLinkedClones)
	}()

	for _, pv := range pvList {
		if pv.Spec.ClaimRef != nil && pv.Status.Phase == v1.VolumeBound {
			svPVC, err := metadataSyncer.supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace).
				Get(ctx, pv.Spec.CSI.VolumeHandle, metav1.GetOptions{})
			if err != nil {
				msg := fmt.Sprintf("failed to retrieve supervisor PVC %q in %q namespace. Error: %+v",
					pv.Spec.CSI.VolumeHandle, supervisorNamespace, err)
				log.Error(msg)
				continue
			}
			if pv.Spec.CSI.VolumeAttributes[common.AttributeDiskType] == common.DiskTypeBlockVolume {
				pvc, err := metadataSyncer.pvcLister.PersistentVolumeClaims(pv.Spec.ClaimRef.Namespace).
					Get(pv.Spec.ClaimRef.Name)
				if err == nil {
					var verified bool
					verified, err = reconcileGuestLinkedCloneFallback(ctx, metadataSyncer.guestClient, pvc, pv, svPVC)
					if verified {
						verifiedLinkedClones++
					}
				}
				if err != nil && !apierrors.IsNotFound(err) {
					failedLinkedClones++
					log.Warnf("FullSync: could not reconcile linked clone metadata for guest PV %q: %v", pv.Name, err)
				}
			}

			// Add label to Supervisor PVC that contains guest cluster details, if not present already.
			key := fmt.Sprintf("%s/%s", metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterName,
				metadataSyncer.configInfo.GetCfg().GC.ClusterDistribution)
			val, ok := svPVC.Labels[key]
			original := svPVC.DeepCopy()
			patchNeeded := false
			if !ok || val != metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID {
				patchNeeded = true
				if svPVC.Labels == nil {
					svPVC.Labels = make(map[string]string)
				}
				svPVC.Labels[key] = metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID
			}

			if metadataSyncer.coCommonInterface.IsFSSEnabled(ctx, common.ImprovedVolumeVisibility) {
				if _, ok := svPVC.Annotations[common.AnnKeyGuestClusterPvc]; !ok {
					guestPvcAnnot := common.BuildGuestPvcAnnotation(
						metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID,
						metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterName,
						pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.Namespace, svPVC.Spec.VolumeName)
					// Marshal the guest cluster annotation to JSON
					jsonAnnotation, err := json.Marshal(guestPvcAnnot)
					if err != nil {
						log.Errorf("failed to marshal guest cluster annotation: %+v", err)
					} else {
						if svPVC.Annotations == nil {
							svPVC.Annotations = make(map[string]string)
						}
						svPVC.Annotations[common.AnnKeyGuestClusterPvc] = string(jsonAnnotation)
						patchNeeded = true
					}
				}
			}

			// Propagate the File Volume Service annotations of the guest PVC, for changes missed by pvcUpdated.
			if applyGuestFVSAnnotations(ctx, metadataSyncer, pv, svPVC) {
				patchNeeded = true
			}

			if patchNeeded {
				err = k8s.PatchObject(ctx, supervisorRuntimeClient, original, svPVC)
				if err != nil {
					msg := fmt.Sprintf("failed to patch supervisor PVC: %q with guest cluster labels in %q namespace."+
						"Error: %+v", pv.Spec.CSI.VolumeHandle, supervisorNamespace, err)
					log.Error(msg)
					continue
				}
			}
			// If SVPVCSnapshotProtectionFinalizer FSS is enabled and the supervisor removes CNS finalizers on
			// guest cluster deletion, add finalizer "cns.vmware.com/pvc-protection" to Supervisor PVC, if not
			// present already, to prevent accidental deletion from supervisor cluster.
			// This is to handle upgrade case, where finalizer gets applied to existing PVCs from earlier TKR release.
			if commonco.IsSVPVCSnapshotFinalizerAddEnabled(ctx, metadataSyncer.coCommonInterface) {
				cnsFinalizerPresent := slices.Contains(svPVC.ObjectMeta.Finalizers, cnsoperatortypes.CNSVolumeFinalizer)
				if !cnsFinalizerPresent {
					original := svPVC.DeepCopy()
					svPVC.ObjectMeta.Finalizers = append(svPVC.ObjectMeta.Finalizers, cnsoperatortypes.CNSVolumeFinalizer)

					err = k8s.PatchObject(ctx, supervisorRuntimeClient, original, svPVC)
					if err != nil {
						msg := fmt.Sprintf("failed to patch supervisor PVC: %q with guest cluster labels in %q namespace."+
							" Error: %+v", pv.Spec.CSI.VolumeHandle, supervisorNamespace, err)
						log.Error(msg)
						continue
					}
				}
			}
		}
	}
	return nil
}

// compareCnsVolumeMetadatas compares input cnsvolumemetadata objects
// and returns false if their labels are not deeply equal.
func compareCnsVolumeMetadatas(guestObject *cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec,
	supervisorObject *cnsvolumemetadatav1alpha1.CnsVolumeMetadataSpec) bool {
	// maps.Equal treats a nil map and an empty map as equal. reflect.DeepEqual does not, and a
	// nil/empty mismatch would be reported as stale on every full sync even though the patch
	// is a no-op (Labels is omitempty, so both serialize to the same JSON).
	return maps.Equal(guestObject.Labels, supervisorObject.Labels) &&
		guestObject.ClusterDistribution == supervisorObject.ClusterDistribution
}

// isReadyVolumeSnapshotContent checks if a VolumeSnapshotContent is ready to be processed.
// It validates that:
// - Driver is VSphereCSIDriver
// - VolumeSnapshotRef.Name is not empty
// - Status is populated and SnapshotHandle is set and not empty
// - ReadyToUse flag is true
func isReadyVolumeSnapshotContent(vsc *snapv1.VolumeSnapshotContent) bool {
	if vsc.Spec.Driver != common.VSphereCSIDriverName {
		return false
	}
	if vsc.Spec.VolumeSnapshotRef.Name == "" {
		return false
	}
	if vsc.Status == nil || vsc.Status.SnapshotHandle == nil || *vsc.Status.SnapshotHandle == "" {
		return false
	}
	return vsc.Status.ReadyToUse != nil && *vsc.Status.ReadyToUse
}

// getGuestAndSupervisorSnapshotClients creates snapshotter clients for both the guest cluster
// and the supervisor cluster, returning the supervisor's REST config alongside so callers can
// reuse it (e.g. to build a controller-runtime client against the supervisor).
func getGuestAndSupervisorSnapshotClients(ctx context.Context, metadataSyncer *metadataSyncInformer) (
	snapshotterClientSet.Interface, snapshotterClientSet.Interface, *restclient.Config, error) {
	log := logger.GetLogger(ctx)
	guestClient, err := k8s.NewSnapshotterClient(ctx)
	if err != nil {
		log.Errorf("failed to create guest snapshotter client. Error: %v", err)
		return nil, nil, nil, err
	}
	supervisorRestConfig := k8s.GetRestClientConfigForSupervisor(ctx,
		metadataSyncer.configInfo.GetCfg().GC.Endpoint, metadataSyncer.configInfo.GetCfg().GC.Port)
	supervisorClient, err := k8s.NewSupervisorSnapshotClient(ctx, supervisorRestConfig)
	if err != nil {
		log.Errorf("failed to create supervisor snapshotter client. Error: %v", err)
		return nil, nil, nil, err
	}
	return guestClient, supervisorClient, supervisorRestConfig, nil
}

// getCachedSnapshotClients returns the guest snapshotter client, supervisor snapshotter client, and a
// supervisor controller-runtime client, lazily creating and caching them on the metadataSyncInformer
// on first use. Subsequent calls — from full sync and from the pvcsiSnapshotDeleted event handler —
// reuse the cached instances instead of constructing fresh HTTP clients each time. It is safe for
// concurrent callers; creation is serialized under snapClientMu.
func getCachedSnapshotClients(ctx context.Context, metadataSyncer *metadataSyncInformer) (
	snapshotterClientSet.Interface, snapshotterClientSet.Interface, client.Client, error) {
	metadataSyncer.snapClientMu.Lock()
	defer metadataSyncer.snapClientMu.Unlock()

	if metadataSyncer.guestSnapClient == nil || metadataSyncer.supervisorSnapClient == nil ||
		metadataSyncer.supervisorSnapRestConf == nil {
		guestClient, supervisorClient, supervisorRestConfig, err :=
			getGuestAndSupervisorSnapshotClients(ctx, metadataSyncer)
		if err != nil {
			return nil, nil, nil, err
		}
		metadataSyncer.guestSnapClient = guestClient
		metadataSyncer.supervisorSnapClient = supervisorClient
		metadataSyncer.supervisorSnapRestConf = supervisorRestConfig
	}
	if metadataSyncer.supervisorSnapRuntimeClient == nil {
		runtimeClient, err := newRuntimeClientWithSnapshotScheme(metadataSyncer.supervisorSnapRestConf)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("failed to create controller-runtime client for "+
				"supervisor cluster. Error: %w", err)
		}
		metadataSyncer.supervisorSnapRuntimeClient = runtimeClient
	}
	return metadataSyncer.guestSnapClient, metadataSyncer.supervisorSnapClient,
		metadataSyncer.supervisorSnapRuntimeClient, nil
}

// vscProcessFunc is a function that processes a single VSC with its supervisor snapshot.
type vscProcessFunc func(ctx context.Context, vsc *snapv1.VolumeSnapshotContent,
	supervisorVS *snapv1.VolumeSnapshot) error

// processVSCsFromGuestCluster iterates through VolumeSnapshotContents from the guest cluster with pagination,
// validates each one, retrieves the corresponding supervisor VolumeSnapshot, and invokes
// a processor function for each valid pair. This consolidates the common pagination and
// retrieval logic between snapshot synchronization operations.
func processVSCsFromGuestCluster(ctx context.Context, guestSnapshotterClient snapshotterClientSet.Interface,
	supervisorSnapshotterClient snapshotterClientSet.Interface, supervisorNamespace string,
	processFunc vscProcessFunc) error {
	log := logger.GetLogger(ctx)

	const pageSize = 500
	listOptions := metav1.ListOptions{Limit: pageSize}
	for {
		vscList, err := guestSnapshotterClient.SnapshotV1().VolumeSnapshotContents().List(ctx, listOptions)
		if err != nil {
			log.Errorf("processVSCsFromGuestCluster: failed to list guest VolumeSnapshotContents. Error: %v", err)
			return err
		}
		if len(vscList.Items) == 0 {
			log.Debugf("processVSCsFromGuestCluster: No more VolumeSnapshotContents in current page")
			break
		}
		log.Debugf("processVSCsFromGuestCluster: Processing page with %d VolumeSnapshotContents", len(vscList.Items))

		if err := processVolumeSnapshotContents(ctx, vscList.Items, supervisorSnapshotterClient, supervisorNamespace,
			processFunc); err != nil {
			return err
		}

		if vscList.Continue == "" {
			break
		}
		listOptions.Continue = vscList.Continue
	}
	return nil
}

// processVolumeSnapshotContents processes a single batch of VSCs.
func processVolumeSnapshotContents(ctx context.Context, vscItems []snapv1.VolumeSnapshotContent,
	supervisorSnapshotterClient snapshotterClientSet.Interface, supervisorNamespace string,
	processFunc vscProcessFunc) error {
	log := logger.GetLogger(ctx)
	for _, vsc := range vscItems {
		if !isReadyVolumeSnapshotContent(&vsc) {
			continue
		}
		// Guest-local NFS snapshots have no Supervisor VolumeSnapshot.
		if common.IsGuestNFSVolumeHandle(*vsc.Status.SnapshotHandle) {
			continue
		}
		supervisorVS, err := supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).
			Get(ctx, *vsc.Status.SnapshotHandle, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				log.Debugf("processVolumeSnapshotContents: supervisor VolumeSnapshot %q not found for VSC %q; skipping",
					*vsc.Status.SnapshotHandle, vsc.Name)
			} else {
				// Transient error (not a clean NotFound): surface it so the missed label/finalizer
				// update is visible. Skip this VSC; the next full sync re-attempts it.
				log.Errorf("processVolumeSnapshotContents: failed to get supervisor VolumeSnapshot %q for VSC %q. "+
					"Skipping. Error: %v", *vsc.Status.SnapshotHandle, vsc.Name, err)
			}
			continue
		}
		if err := processFunc(ctx, &vsc, supervisorVS); err != nil {
			log.Debugf("processVolumeSnapshotContents: processor failed for VSC %q. Error: %v", vsc.Name, err)
			// Continue processing other VSCs even if one fails
			continue
		}
	}
	return nil
}

// newRuntimeClientWithSnapshotScheme builds a controller-runtime client for the given REST config
// with the VolumeSnapshot v1 scheme registered, which is required for patching VolumeSnapshot
// and VolumeSnapshotContent objects.
func newRuntimeClientWithSnapshotScheme(restConfig *restclient.Config) (client.Client, error) {
	scheme := runtime.NewScheme()
	if err := snapv1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("failed to add VolumeSnapshot scheme: %w", err)
	}
	return client.New(restConfig, client.Options{Scheme: scheme})
}

// markSnapshotAnnotation ensures the guest-cluster-snapshot annotation on the supervisor
// VolumeSnapshot matches the value derived from the corresponding guest VolumeSnapshotContent. It
// mutates svVS in place and returns true when the annotation had to be written (i.e. a patch is
// required).
//
// It is both idempotent and self-healing: it is a no-op (returns false) only when the existing
// annotation already equals the desired value. When the annotation is missing, partially cleared
// (e.g. by removeSnapshotAnnotation after the guest snapshot disappeared) or otherwise stale, it
// rebuilds the full value so the identity fields are restored once the guest snapshot is observed
// again — closing the window where a partially-cleared annotation would never be repopulated.
func markSnapshotAnnotation(svVS *snapv1.VolumeSnapshot, guestVSC *snapv1.VolumeSnapshotContent,
	clusterName string) (bool, error) {
	guestSnapAnnot := common.BuildGuestSnapshotAnnotation(clusterName,
		guestVSC.Spec.VolumeSnapshotRef.Name, guestVSC.Spec.VolumeSnapshotRef.Namespace, guestVSC.Name)
	jsonAnnotation, err := json.Marshal(guestSnapAnnot)
	if err != nil {
		return false, fmt.Errorf("failed to marshal guest cluster snapshot annotation: %w", err)
	}
	// json.Marshal sorts map keys, so the serialized form is deterministic and safe to compare.
	if existing, ok := svVS.Annotations[common.AnnKeyGuestClusterSnapshot]; ok && existing == string(jsonAnnotation) {
		return false, nil
	}
	if svVS.Annotations == nil {
		svVS.Annotations = make(map[string]string)
	}
	svVS.Annotations[common.AnnKeyGuestClusterSnapshot] = string(jsonAnnotation)
	return true, nil
}

// removeSnapshotAnnotation selectively clears the guest snapshot identity fields (name and
// namespace) from the guest-cluster-snapshot annotation on the supervisor VolumeSnapshot while
// preserving the cluster-identity field (clusterName) and the VolumeSnapshotContent name
// (volumeSnapshotContentName) for auditing. This mirrors the PVC cleanup in pvcsiVolumeDeleted,
// which retains cluster-identity fields after the guest object is gone. It is used when the
// corresponding guest snapshot no longer exists.
//
// It deliberately leaves the guest-cluster ownership label intact, because the CNSSnapshotFinalizer
// cleanup path (RemoveCNSFinalizerFromSnapIfTKGClusterDeleted) parses that label to identify the
// owning guest cluster. It mutates svVS in place and returns true when the annotation was changed
// (i.e. a patch is required); it is an idempotent no-op (returns false) once the snapshot identity
// fields are already cleared, so the full-sync reconcile does not patch on every pass.
func removeSnapshotAnnotation(ctx context.Context, svVS *snapv1.VolumeSnapshot) bool {
	log := logger.GetLogger(ctx)
	annVal, ok := svVS.Annotations[common.AnnKeyGuestClusterSnapshot]
	if !ok {
		return false
	}
	var annMap map[string]string
	if jsonErr := json.Unmarshal([]byte(annVal), &annMap); jsonErr != nil {
		// Unparseable annotation: we cannot selectively preserve fields, so remove it entirely.
		log.Warnf("failed to unmarshal %s on VolumeSnapshot %q: %v; removing annotation entirely",
			common.AnnKeyGuestClusterSnapshot, svVS.Name, jsonErr)
		delete(svVS.Annotations, common.AnnKeyGuestClusterSnapshot)
		return true
	}
	// Selectively clear the guest snapshot identity fields; only name and namespace are cleared.
	// Cluster-identity (clusterName) and the VolumeSnapshotContent name (volumeSnapshotContentName)
	// are preserved for auditing.
	changed := false
	for _, k := range []string{
		common.GuestClusterAnnotKeyName,
		common.GuestClusterAnnotKeyNamespace,
	} {
		if _, present := annMap[k]; present {
			delete(annMap, k)
			changed = true
		}
	}
	if !changed {
		return false
	}
	updated, marshalErr := json.Marshal(annMap)
	if marshalErr != nil {
		log.Warnf("failed to re-marshal %s on VolumeSnapshot %q: %v; removing annotation entirely",
			common.AnnKeyGuestClusterSnapshot, svVS.Name, marshalErr)
		delete(svVS.Annotations, common.AnnKeyGuestClusterSnapshot)
		return true
	}
	svVS.Annotations[common.AnnKeyGuestClusterSnapshot] = string(updated)
	return true
}

// clearSupervisorSnapshotAnnotation clears the guest-snapshot identity fields from the supervisor
// VolumeSnapshot via removeSnapshotAnnotation, but ONLY when the annotation positively confirms it
// belongs to the dynamically-provisioned VSC whose name we derived ("snapcontent-<uid>", passed as
// guestVSCName). The annotation must parse and its volumeSnapshotContentName must equal guestVSCName.
//
// Any other state — annotation absent, unparseable, or referencing a different/empty VSC name — is
// treated as "cannot safely conclude this is a deleted dynamic snapshot", so the annotation is left
// untouched. This deliberately errs on the side of not stripping a statically-provisioned snapshot's
// annotation (whose VSC name does not follow the convention) rather than risk removing it. It mutates
// svVS in place and returns true when a patch is required.
func clearSupervisorSnapshotAnnotation(ctx context.Context, svVS *snapv1.VolumeSnapshot,
	guestVSCName string) bool {
	log := logger.GetLogger(ctx)
	annVal, ok := svVS.Annotations[common.AnnKeyGuestClusterSnapshot]
	if !ok {
		return false
	}
	var annMap map[string]string
	if jsonErr := json.Unmarshal([]byte(annVal), &annMap); jsonErr != nil {
		log.Debugf("reconcileSupervisorSnapshotAnnotations: skipping supervisor VolumeSnapshot %q; "+
			"annotation %s is unparseable (%v), leaving it untouched",
			svVS.Name, common.AnnKeyGuestClusterSnapshot, jsonErr)
		return false
	}
	if vscName := annMap[common.GuestClusterAnnotKeyVSCName]; vscName != guestVSCName {
		log.Debugf("reconcileSupervisorSnapshotAnnotations: skipping supervisor VolumeSnapshot %q; "+
			"annotation references VSC %q, not derived name %q (possibly static provisioning)",
			svVS.Name, vscName, guestVSCName)
		return false
	}
	return removeSnapshotAnnotation(ctx, svVS)
}

// setGuestClusterDetailsOnSupervisorSnapshot adds the guest-cluster ownership label and the
// CNSSnapshotFinalizer to supervisor VolumeSnapshots created by this guest cluster. It walks the
// guest cluster's VolumeSnapshotContents and patches the corresponding supervisor VolumeSnapshot.
// It is gated by the SVPVCSnapshotProtectionFinalizer FSS by its caller. The finalizer is added only
// when addFinalizer is true, i.e. the supervisor removes it on guest cluster deletion
// (see commonco.IsSVPVCSnapshotFinalizerAddEnabled); the label is always added.
//
// NOTE: the guest-cluster-snapshot annotation (ImprovedVolumeVisibility FSS) is intentionally NOT
// handled here; that lives in reconcileSupervisorSnapshotAnnotations so the annotation add/remove
// logic stays self-contained and decoupled from the label/finalizer protection workflow.
func setGuestClusterDetailsOnSupervisorSnapshot(ctx context.Context, metadataSyncer *metadataSyncInformer,
	supervisorNamespace string, addFinalizer bool) error {
	log := logger.GetLogger(ctx)
	log.Debugf("Fullsync: Querying guest cluster API server for all VSC objects.")
	snapshotterClient, supervisorSnapshotterClient, supervisorRuntimeClient, err :=
		getCachedSnapshotClients(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("setGuestClusterDetailsOnSupervisorSnapshot: failed to create snapshotter clients. Error: %v", err)
		return err
	}

	// Add the guest-cluster ownership label and CNSSnapshotFinalizer on the supervisor
	// VolumeSnapshot. All applicable mutations are batched into a single PatchObject call.
	processFunc := func(ctx context.Context, vsc *snapv1.VolumeSnapshotContent, svVS *snapv1.VolumeSnapshot) error {
		original := svVS.DeepCopy()
		patchNeeded := false

		// Add label to Supervisor Snapshot that contains guest cluster details, if not present already.
		key := fmt.Sprintf("%s/%s", metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterName,
			metadataSyncer.configInfo.GetCfg().GC.ClusterDistribution)
		if val, ok := svVS.Labels[key]; !ok || val != metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID {
			if svVS.Labels == nil {
				svVS.Labels = make(map[string]string)
			}
			svVS.Labels[key] = metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID
			patchNeeded = true
		}
		// Add finalizer "cns.vmware.com/volumesnapshot-protection" to Supervisor snapshot, if not present
		// already, to prevent accidental deletion from supervisor cluster.
		if addFinalizer && !slices.Contains(svVS.ObjectMeta.Finalizers, cnsoperatortypes.CNSSnapshotFinalizer) {
			svVS.ObjectMeta.Finalizers = append(svVS.ObjectMeta.Finalizers, cnsoperatortypes.CNSSnapshotFinalizer)
			patchNeeded = true
		}

		if patchNeeded {
			if err := k8s.PatchObject(ctx, supervisorRuntimeClient, original, svVS); err != nil {
				return fmt.Errorf("failed to patch supervisor Snapshot %q with guest cluster details in %q namespace. Error: %w",
					*vsc.Status.SnapshotHandle, supervisorNamespace, err)
			}
		}
		return nil
	}

	return processVSCsFromGuestCluster(ctx, snapshotterClient, supervisorSnapshotterClient, supervisorNamespace,
		processFunc)
}

// syncSupervisorSnapshotAnnotations wires up the snapshotter clients and delegates the
// guest-cluster-snapshot annotation reconcile to reconcileSupervisorSnapshotAnnotations. It is
// gated by the ImprovedVolumeVisibility FSS by its caller.
func syncSupervisorSnapshotAnnotations(ctx context.Context, metadataSyncer *metadataSyncInformer,
	supervisorNamespace string) error {
	log := logger.GetLogger(ctx)
	guestSnapshotterClient, supervisorSnapshotterClient, supervisorRuntimeClient, err :=
		getCachedSnapshotClients(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("syncSupervisorSnapshotAnnotations: failed to create snapshotter clients. Error: %v", err)
		return err
	}
	return reconcileSupervisorSnapshotAnnotations(ctx,
		guestSnapshotterClient, supervisorSnapshotterClient, supervisorRuntimeClient,
		supervisorNamespace,
		metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterUID,
		metadataSyncer.configInfo.GetCfg().GC.TanzuKubernetesClusterName)
}

// reconcileSupervisorSnapshotAnnotations performs a single-pass, two-way reconcile of ONLY the
// guest-cluster-snapshot annotation on supervisor VolumeSnapshots that belong to this guest
// cluster.
//
// It lists supervisor VolumeSnapshots in supervisorNamespace once and, for each VolumeSnapshot
// whose name is prefixed with "<clusterUID>-" (created by this guest cluster via the pvCSI
// CreateSnapshot path), derives the dynamically-provisioned guest VolumeSnapshotContent name
// ("snapcontent-<uid>") and looks it up in the guest cluster:
//
//   - guest VSC exists -> markSnapshotAnnotation (add/backfill the annotation if missing).
//   - guest VSC gone    -> removeSnapshotAnnotation (strip the annotation). The ownership label,
//     managed by setGuestClusterDetailsOnSupervisorSnapshot, is deliberately left untouched.
//
// Transient errors on the guest VSC lookup are skipped (never treated as "deleted") so a flaky
// guest API call cannot wrongly strip annotations.
func reconcileSupervisorSnapshotAnnotations(ctx context.Context,
	guestSnapshotterClient, supervisorSnapshotterClient snapshotterClientSet.Interface,
	supervisorRuntimeClient client.Client, supervisorNamespace, clusterUID, clusterName string) error {
	log := logger.GetLogger(ctx)

	if clusterUID == "" {
		return logger.LogNewError(log, "reconcileSupervisorSnapshotAnnotations: guest cluster UID is empty; "+
			"cannot safely reconcile supervisor snapshot annotations")
	}
	namePrefix := clusterUID + "-"

	const pageSize = 500

	listOptions := metav1.ListOptions{Limit: pageSize}
	for {
		svVSList, err := supervisorSnapshotterClient.SnapshotV1().VolumeSnapshots(supervisorNamespace).
			List(ctx, listOptions)
		if err != nil {
			log.Errorf("reconcileSupervisorSnapshotAnnotations: failed to list supervisor VolumeSnapshots "+
				"in namespace %q. Error: %v", supervisorNamespace, err)
			return err
		}

		for i := range svVSList.Items {
			svVS := &svVSList.Items[i]
			// Only consider supervisor VolumeSnapshots created by this guest cluster.
			if !strings.HasPrefix(svVS.Name, namePrefix) {
				continue
			}
			// Reconstruct the dynamically-provisioned guest VolumeSnapshotContent name. The
			// supervisor VolumeSnapshot name is "<clusterUID>-<guestVS.UID>" and the guest VSC is
			// named "snapcontent-<guestVS.UID>" (external-snapshotter dynamic naming convention).
			guestVSCName := "snapcontent-" + strings.TrimPrefix(svVS.Name, namePrefix)
			guestVSC, getErr := guestSnapshotterClient.SnapshotV1().VolumeSnapshotContents().
				Get(ctx, guestVSCName, metav1.GetOptions{})

			original := svVS.DeepCopy()
			patchNeeded := false

			switch {
			case getErr == nil:
				// Guest VSC exists. Trust it only once it is a ready vSphere snapshot whose handle
				// maps back to this supervisor VolumeSnapshot.
				if !isReadyVolumeSnapshotContent(guestVSC) ||
					guestVSC.Status == nil || guestVSC.Status.SnapshotHandle == nil ||
					*guestVSC.Status.SnapshotHandle != svVS.Name {
					continue
				}
				// A guest VSC can outlive its guest VolumeSnapshot under a Retain deletion policy.
				// Only (re)populate the annotation when the guest VolumeSnapshot itself still exists;
				// otherwise full sync would resurrect identity fields that the delete event already
				// cleared, oscillating on every pass. If the guest VolumeSnapshot is gone, treat it as
				// deleted and clear the identity fields instead — never update a supervisor
				// VolumeSnapshot for a guest VolumeSnapshot we no longer have.
				vsRef := guestVSC.Spec.VolumeSnapshotRef
				_, vsErr := guestSnapshotterClient.SnapshotV1().VolumeSnapshots(vsRef.Namespace).
					Get(ctx, vsRef.Name, metav1.GetOptions{})
				switch {
				case vsErr == nil:
					changed, mErr := markSnapshotAnnotation(svVS, guestVSC, clusterName)
					if mErr != nil {
						log.Errorf("reconcileSupervisorSnapshotAnnotations: failed to build annotation for "+
							"supervisor VolumeSnapshot %q. Error: %v", svVS.Name, mErr)
					} else if changed {
						patchNeeded = true
					}
				case apierrors.IsNotFound(vsErr):
					if clearSupervisorSnapshotAnnotation(ctx, svVS, guestVSCName) {
						patchNeeded = true
					}
				default:
					log.Errorf("reconcileSupervisorSnapshotAnnotations: transient error fetching guest "+
						"VolumeSnapshot %q/%q for supervisor VolumeSnapshot %q. Skipping. Error: %v",
						vsRef.Namespace, vsRef.Name, svVS.Name, vsErr)
					continue
				}
			case apierrors.IsNotFound(getErr):
				// Guest VSC no longer exists, so the guest snapshot is gone. Clear the identity fields.
				if clearSupervisorSnapshotAnnotation(ctx, svVS, guestVSCName) {
					patchNeeded = true
				}
			default:
				log.Errorf("reconcileSupervisorSnapshotAnnotations: transient error fetching guest VSC %q for "+
					"supervisor VolumeSnapshot %q. Skipping. Error: %v", guestVSCName, svVS.Name, getErr)
				continue
			}

			if patchNeeded {
				if err := k8s.PatchObject(ctx, supervisorRuntimeClient, original, svVS); err != nil {
					log.Errorf("reconcileSupervisorSnapshotAnnotations: failed to patch supervisor "+
						"VolumeSnapshot %q in namespace %q. Error: %v", svVS.Name, supervisorNamespace, err)
					continue
				}
			}
		}

		if svVSList.Continue == "" {
			break
		}
		listOptions.Continue = svVSList.Continue
	}
	return nil
}

// reconcileGuestSnapshotAnnotation reconciles the change-id annotation between supervisor and guest snapshots
func reconcileGuestSnapshotAnnotation(
	ctx context.Context,
	supervisorVS *snapv1.VolumeSnapshot,
	guestVS *snapv1.VolumeSnapshot,
	guestRuntimeClient client.Client) error {

	log := logger.GetLogger(ctx)

	// Reconcile VolumeSnapshotChangeIDKey annotation only
	supervisorChangeID, supervisorHasChangeID := supervisorVS.Annotations[common.VolumeSnapshotChangeIDKey]
	guestChangeID, guestHasChangeID := guestVS.Annotations[common.VolumeSnapshotChangeIDKey]

	// Add change-id annotation only if:
	// 1. Supervisor cluster has the annotation but guest cluster doesn't
	// 2. Supervisor cluster has a non-empty value but guest cluster has an empty value
	if supervisorHasChangeID && supervisorChangeID != "" && (!guestHasChangeID || guestChangeID == "") {
		log.Infof(
			"reconcileGuestSnapshotAnnotation: Guest VolumeSnapshot %q/%q "+
				"missing annotation %q (supervisor has value: %q)",
			guestVS.Namespace, guestVS.Name, common.VolumeSnapshotChangeIDKey, supervisorChangeID)

		// Patch the guest VolumeSnapshot with the change-id annotation
		original := guestVS.DeepCopy()
		if guestVS.Annotations == nil {
			guestVS.Annotations = make(map[string]string)
		}
		guestVS.Annotations[common.VolumeSnapshotChangeIDKey] = supervisorChangeID

		err := k8s.PatchObject(ctx, guestRuntimeClient, original, guestVS)
		if err != nil {
			log.Warnf(
				"reconcileGuestSnapshotAnnotation: failed to patch guest VolumeSnapshot %q/%q "+
					"with annotation %q=%q. Error: %v",
				guestVS.Namespace, guestVS.Name,
				common.VolumeSnapshotChangeIDKey, supervisorChangeID, err)
			return err
		}
		log.Infof(
			"reconcileGuestSnapshotAnnotation: Successfully patched guest VolumeSnapshot %q/%q "+
				"with annotation %q=%q",
			guestVS.Namespace, guestVS.Name,
			common.VolumeSnapshotChangeIDKey, supervisorChangeID)
		return nil
	}
	return nil
}

// syncGuestPvcCBTLabel mirrors cns.vmware.com/cbt-active label from each Supervisor PVC onto the
// corresponding guest cluster PVC so that data-protection consumers on the guest can use the same
// label selector to discover CBT-eligible volumes without additional CNS queries.
//
// For every bound vSphere block-volume PV in the guest cluster the function:
//  1. Reads all Supervisor PVCs for the guest namespace with a single List call (N API-server
//     round-trips → 1) and indexes them by name.
//  2. Compares the cns.vmware.com/cbt-active label on the supervisor PVC with the guest PVC (read
//     from the informer cache).
//  3. Applies a JSON merge-patch to add or remove the label when they differ.
//
// Failures per PVC are logged at Warn and skipped; the next fullsync tick re-converges.
func syncGuestPvcCBTLabel(ctx context.Context, metadataSyncer *metadataSyncInformer,
	supervisorNamespace string) error {
	log := logger.GetLogger(ctx)
	log.Debugf("syncGuestPvcCBTLabel: starting CBT label mirror for supervisor namespace %q", supervisorNamespace)

	pvList, err := getPVsInBoundAvailableOrReleased(ctx, metadataSyncer)
	if err != nil {
		return fmt.Errorf("syncGuestPvcCBTLabel: failed to list guest PVs: %w", err)
	}

	// Pre-filter to the PVs that actually need CBT processing.
	type guestPVs struct {
		svPVCName      string
		guestNamespace string
		guestPVCName   string
	}
	var filteredGuestPVs []guestPVs
	for _, pv := range pvList {
		if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != common.VSphereCSIDriverName ||
			pv.Spec.CSI.VolumeHandle == "" {
			continue
		}
		if pv.Spec.CSI.VolumeAttributes == nil ||
			pv.Spec.CSI.VolumeAttributes[common.AttributeDiskType] != common.DiskTypeBlockVolume {
			continue
		}
		if pv.Status.Phase != v1.VolumeBound || pv.Spec.ClaimRef == nil {
			continue
		}
		filteredGuestPVs = append(filteredGuestPVs, guestPVs{
			svPVCName:      pv.Spec.CSI.VolumeHandle,
			guestNamespace: pv.Spec.ClaimRef.Namespace,
			guestPVCName:   pv.Spec.ClaimRef.Name,
		})
	}

	if len(filteredGuestPVs) == 0 {
		log.Debugf("syncGuestPvcCBTLabel: no filteredGuestPVs block PVs found; nothing to do")
		return nil
	}

	// Fetch all supervisor PVCs for the guest namespace in a single List call and index them by name
	// so the per-PV loop below is O(1) with no additional round-trips to the API server.
	svPVCList, err := metadataSyncer.supervisorClient.CoreV1().
		PersistentVolumeClaims(supervisorNamespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("syncGuestPvcCBTLabel: failed to list supervisor PVCs in namespace %q: %w",
			supervisorNamespace, err)
	}
	svPVCByName := make(map[string]*v1.PersistentVolumeClaim, len(svPVCList.Items))
	for i := range svPVCList.Items {
		svPVCByName[svPVCList.Items[i].Name] = &svPVCList.Items[i]
	}

	guestKubeClient, err := k8sNewClient(ctx)
	if err != nil {
		return fmt.Errorf("syncGuestPvcCBTLabel: failed to create guest kube client: %w", err)
	}

	patched, skipped := 0, 0
	for _, e := range filteredGuestPVs {
		svPVC, ok := svPVCByName[e.svPVCName]
		if !ok {
			log.Warnf("syncGuestPvcCBTLabel: supervisor PVC %q not found in namespace %q; skipping",
				e.svPVCName, supervisorNamespace)
			skipped++
			continue
		}

		svHasLabel := svPVC.Labels[isCBTActiveLabel] == isCBTActiveLabelVal

		guestPVC, err := metadataSyncer.pvcLister.
			PersistentVolumeClaims(e.guestNamespace).Get(e.guestPVCName)
		if err != nil {
			log.Warnf("syncGuestPvcCBTLabel: failed to get guest PVC %s/%s: %v; skipping",
				e.guestNamespace, e.guestPVCName, err)
			skipped++
			continue
		}

		if (guestPVC.Labels[isCBTActiveLabel] == isCBTActiveLabelVal) == svHasLabel {
			continue // already in sync
		}

		patchBytes, err := buildCBTLabelPatch(svHasLabel)
		if err != nil {
			log.Warnf("syncGuestPvcCBTLabel: failed to build patch for guest PVC %s/%s: %v",
				e.guestNamespace, e.guestPVCName, err)
			skipped++
			continue
		}
		if _, err = guestKubeClient.CoreV1().PersistentVolumeClaims(e.guestNamespace).
			Patch(ctx, e.guestPVCName, types.MergePatchType, patchBytes, metav1.PatchOptions{}); err != nil {
			log.Warnf("syncGuestPvcCBTLabel: failed to patch guest PVC %s/%s: %v",
				e.guestNamespace, e.guestPVCName, err)
			skipped++
			continue
		}
		patched++
		if svHasLabel {
			log.Infof("syncGuestPvcCBTLabel: added %s on guest PVC %s/%s (supervisor PVC %s)",
				isCBTActiveLabel, e.guestNamespace, e.guestPVCName, e.svPVCName)
		} else {
			log.Infof("syncGuestPvcCBTLabel: removed %s from guest PVC %s/%s (supervisor PVC %s)",
				isCBTActiveLabel, e.guestNamespace, e.guestPVCName, e.svPVCName)
		}
	}
	log.Infof("syncGuestPvcCBTLabel: completed — %d PVC(s) patched, %d skipped", patched, skipped)
	return nil
}

// setChangeIDAnnotationOnGuestClusterSnapshot reconciles the VolumeSnapshotChangeIDKey annotation on guest cluster
// VolumeSnapshots from corresponding supervisor VolumeSnapshots if it is not present yet.
// This handles the case where the change-id annotation on the supervisor is available later after
// the initial CreateSnapshot call, or when annotation attempt failed on the guest side during
// the initial snapshot creation but succeeded on the supervisor side.
func setChangeIDAnnotationOnGuestClusterSnapshot(ctx context.Context, metadataSyncer *metadataSyncInformer,
	supervisorNamespace string) error {
	log := logger.GetLogger(ctx)
	log.Debugf("Fullsync: setChangeIDAnnotationOnGuestClusterSnapshot called")
	guestSnapshotterClient, supervisorSnapshotterClient, _, err :=
		getGuestAndSupervisorSnapshotClients(ctx, metadataSyncer)
	if err != nil {
		log.Errorf("setChangeIDAnnotationOnGuestClusterSnapshot: failed to create snapshotter clients. Error: %v", err)
		return err
	}
	guestRestConfig, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("setChangeIDAnnotationOnGuestClusterSnapshot: failed to get guest rest config. Error: %v", err)
		return err
	}
	guestRuntimeClient, err := newRuntimeClientWithSnapshotScheme(guestRestConfig)
	if err != nil {
		log.Errorf("setChangeIDAnnotationOnGuestClusterSnapshot: failed to create guest controller-runtime client. Error: %v",
			err)
		return err
	}

	// Define the processor for guest snapshots
	processFunc := func(ctx context.Context, vsc *snapv1.VolumeSnapshotContent,
		supervisorVS *snapv1.VolumeSnapshot) error {
		// Get the guest VolumeSnapshot referenced by the VSC
		guestVS, err := guestSnapshotterClient.SnapshotV1().
			VolumeSnapshots(vsc.Spec.VolumeSnapshotRef.Namespace).
			Get(ctx, vsc.Spec.VolumeSnapshotRef.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("guest VolumeSnapshot %q/%q not found referenced by VSC %q. Error: %w",
				vsc.Spec.VolumeSnapshotRef.Namespace, vsc.Spec.VolumeSnapshotRef.Name, vsc.Name, err)
		}
		// Reconcile the annotation
		return reconcileGuestSnapshotAnnotation(ctx, supervisorVS, guestVS, guestRuntimeClient)
	}

	if err := processVSCsFromGuestCluster(ctx, guestSnapshotterClient, supervisorSnapshotterClient, supervisorNamespace,
		processFunc); err != nil {
		return err
	}

	log.Infof("setChangeIDAnnotationOnGuestClusterSnapshot: Completed. Annotated VolumeSnapshots with change-id")
	return nil
}
