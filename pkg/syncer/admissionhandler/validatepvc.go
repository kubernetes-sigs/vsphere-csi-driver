package admissionhandler

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/k8sorchestrator"

	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"

	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	snapshotterClientSet "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

var (
	// newK8sClient and newSnapshotterClient are package-level function variables
	// that default to the real constructors. Tests can override them to inject
	// fake clients without relying on architecture-specific monkey patching.
	newK8sClient         func(ctx context.Context) (clientset.Interface, error)            = k8s.NewClient
	newSnapshotterClient func(ctx context.Context) (snapshotterClientSet.Interface, error) = k8s.NewSnapshotterClient
)

const (
	ExpandVolumeWithSnapshotErrorMessage = "Expanding volume with snapshots is not allowed. " +
		"Please delete the existing snapshots before expanding the volume"
	ExpandLinkedCloneVolumeErrorMessage    = "Expanding linked clone volume is not allowed"
	UpdateLinkedCloneVolumeAnnErrorMessage = "Cannot update linked clone volume annotations after creation"
	DeleteVolumeWithSnapshotErrorMessage   = "Deleting volume with snapshots is not allowed"
	VACChangeFeatureDisabledErrorMessage   = "VolumeAttributesClass modification is not allowed: " +
		"VM_PVC_STORAGE_POLICY_MUTABILITY feature is disabled"
	VACChangeAPINotServedErrorMessage = "VolumeAttributesClass modification is not allowed: " +
		"the VolumeAttributesClass API is not served by this cluster"
	VACChangeFileVolumeErrorMessage = "VolumeAttributesClass modification is not allowed: " +
		"VAC update is not supported for file volumes"
	VACChangeHostLocalErrorMessage = "VolumeAttributesClass modification is not allowed: " +
		"VAC update is not supported to or from a host local storage policy"
	VACChangeCompatibilityCheckFailedErrorMessage = "VolumeAttributesClass modification is not allowed: " +
		"the host-local storage policy compatibility check could not be completed"
)

// hostLocalStorageClassAnn is "true" on StorageClasses/VACs backed by a host local policy.
const hostLocalStorageClassAnn = "cns.vmware.com/hostLocalPolicy"

// vacAPIGroupVersion is the GA VolumeAttributesClass API version required for VAC-based
// modification to be supported. VAC-based modification is only supported on Kubernetes 1.34+
// guest clusters serving the GA API; pre-1.34 guests serving only the beta storage.k8s.io/v1beta1
// API are not supported.
const vacAPIGroupVersion = "storage.k8s.io/v1"

// isVolumeAttributesClassServed reports whether the guest cluster serves the GA
// VolumeAttributesClass API (vacAPIGroupVersion). It is a package variable so tests can
// substitute a fake.
var isVolumeAttributesClassServed = func(ctx context.Context) (bool, error) {
	kubeClient, err := newK8sClient(ctx)
	if err != nil {
		return false, err
	}
	resourceList, err := kubeClient.Discovery().ServerResourcesForGroupVersion(vacAPIGroupVersion)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for _, resource := range resourceList.APIResources {
		if resource.Name == common.VolumeAttributesClassResourceName {
			return true, nil
		}
	}
	return false, nil
}

// detectVACChange compares VolumeAttributesClassName between old and new PVC and returns whether
// a change was detected, along with the old and new VAC names.
func detectVACChange(oldPVC, newPVC corev1.PersistentVolumeClaim) (bool, string, string) {
	oldVAC := ""
	if oldPVC.Spec.VolumeAttributesClassName != nil {
		oldVAC = *oldPVC.Spec.VolumeAttributesClassName
	}
	newVAC := ""
	if newPVC.Spec.VolumeAttributesClassName != nil {
		newVAC = *newPVC.Spec.VolumeAttributesClassName
	}
	return oldVAC != newVAC, oldVAC, newVAC
}

// getVolumeMode returns the PVC's VolumeMode, defaulting to Filesystem when unset.
// The API server defaults VolumeMode on stored PVCs, so it is normally populated by the time
// a webhook sees the object, but an object built via server-side apply or an older stored
// object can still arrive with it unset.
func getVolumeMode(pvc corev1.PersistentVolumeClaim) corev1.PersistentVolumeMode {
	if pvc.Spec.VolumeMode == nil {
		return corev1.PersistentVolumeFilesystem
	}
	return *pvc.Spec.VolumeMode
}

// validatePVC helps validate AdmissionReview requests for PersistentVolumeClaim.
func validatePVC(ctx context.Context, req *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	return validatePVCForCluster(ctx, req, false)
}

func validatePVCForCluster(ctx context.Context, req *admissionv1.AdmissionRequest,
	guest bool) *admissionv1.AdmissionResponse {
	if !featureGateBlockVolumeSnapshotEnabled && !featureIsVACPolicyMutabilityEnabled {
		// If none of the features backed by this function are enabled, skip
		// validation for PersistentVolumeClaim.
		return &admissionv1.AdmissionResponse{
			Allowed: true,
		}
	}

	if req.Operation != admissionv1.Update && req.Operation != admissionv1.Delete {
		// If AdmissionReview request operation is out of expectation,
		// skip validation for PersistentVolumeClaim.
		return &admissionv1.AdmissionResponse{
			Allowed: true,
		}
	}

	log := logger.GetLogger(ctx)
	var result *metav1.Status
	allowed := true

	switch req.Kind.Kind {
	case "PersistentVolumeClaim":
		oldPVC := corev1.PersistentVolumeClaim{}
		log.Debugf("validatePVC called with the request name=%q namespace=%q", req.Name, req.Namespace)
		// req.OldObject is null for CREATE and CONNECT operations.
		if err := json.Unmarshal(req.OldObject.Raw, &oldPVC); err != nil {
			log.Errorf("error deserializing old pvc: %v. skipping validation.", err)
			return &admissionv1.AdmissionResponse{
				// skip validation if there is pvc deserialization error
				Allowed: true,
			}
		}
		oldReq := oldPVC.Spec.Resources.Requests[corev1.ResourceStorage]

		if isFileVolume(oldPVC.Spec.AccessModes, getVolumeMode(oldPVC)) {
			log.Info("PVC is a file volume. skipping validation.")
			return &admissionv1.AdmissionResponse{
				// skip validation if the pvc is not RWO
				Allowed: true,
			}
		}
		var newPVC corev1.PersistentVolumeClaim
		var newReq resource.Quantity
		if req.Operation != admissionv1.Delete {
			newPVC = corev1.PersistentVolumeClaim{}
			log.Debugf("validatePVC: deserializing new PVC name=%q namespace=%q", req.Name, req.Namespace)
			// req.Object is null for DELETE operations.
			if err := json.Unmarshal(req.Object.Raw, &newPVC); err != nil {
				log.Errorf("error deserializing old pvc: %v. skipping validation.", err)
				return &admissionv1.AdmissionResponse{
					// skip validation if there is pvc deserialization error
					Allowed: true,
				}
			}
			newReq = newPVC.Spec.Resources.Requests[corev1.ResourceStorage]
		} else {
			reclaimPolicy, err := getPVReclaimPolicyForPVC(ctx, oldPVC)
			if err != nil {
				log.Warnf("error getting reclaim policy for pvc: %v. skipping validation.", err)
				return &admissionv1.AdmissionResponse{
					// skip validation if there is any error in getting reclaim policy for pvc
					Allowed: true,
				}
			}

			if reclaimPolicy != corev1.PersistentVolumeReclaimDelete {
				log.Info("the reclaim policy of PVC is not Delete. skipping validation.")
				return &admissionv1.AdmissionResponse{
					// skip validation if the reclaim policy of PVC is not Delete
					Allowed: true,
				}
			}
		}

		// Check the volume independently of snapshot enumeration. A snapshot API
		// failure must not turn a linked clone into an expandable volume.
		if featureIsLinkedCloneSupportEnabled && req.Operation == admissionv1.Update {
			expanding := newReq.Cmp(oldReq) > 0
			oldValue, oldRequested := oldPVC.Annotations[common.AnnKeyLinkedClone]
			newValue, newRequested := newPVC.Annotations[common.AnnKeyLinkedClone]
			changed := oldRequested != newRequested || oldValue != newValue
			if guest && (changed || expanding) {
				// Only allow removing stale request metadata from an ordinary volume.
				if changed && (newRequested || common.IsLinkedCloneFallback(&oldPVC)) {
					return denyCloneOperation(UpdateLinkedCloneVolumeAnnErrorMessage)
				}
				linked, err := isGuestLinkedClone(ctx, nil, &oldPVC)
				if err != nil {
					return denyCloneOperation(err.Error())
				}
				if linked {
					if changed {
						return denyCloneOperation(UpdateLinkedCloneVolumeAnnErrorMessage)
					}
					return denyCloneOperation(ExpandLinkedCloneVolumeErrorMessage)
				}
			} else if !guest && oldValue == "true" {
				if changed {
					return denyCloneOperation(UpdateLinkedCloneVolumeAnnErrorMessage)
				}
				if expanding && !common.IsLinkedCloneFallback(&oldPVC) {
					return denyCloneOperation(ExpandLinkedCloneVolumeErrorMessage)
				}
			}
		}

		// only admit PVC deletion or expansion events.
		if req.Operation == admissionv1.Delete || req.Operation == admissionv1.Update && newReq.Cmp(oldReq) > 0 {
			// Check if the namespace is being deleted for PVC deletion operations
			if req.Operation == admissionv1.Delete && isNamespaceBeingDeleted(ctx, oldPVC.Namespace) {
				log.Infof("Allowing PVC %s/%s deletion as namespace %s is being deleted",
					oldPVC.Namespace, oldPVC.Name, oldPVC.Namespace)
				return &admissionv1.AdmissionResponse{
					Allowed: true,
					Result: &metav1.Status{
						Reason: "Namespace is being deleted",
					},
				}
			}

			snapshots, err := getSnapshotsForPVC(ctx, oldPVC.Namespace, oldPVC.Name)
			if err != nil {
				log.Warnf("error getting snapshots for pvc: %v. skipping validation.", err)
				return &admissionv1.AdmissionResponse{
					// skip validation if there is any error in getting volume snapshots associated with the pvc
					Allowed: true,
				}
			}
			if len(snapshots) != 0 {
				allowed = false
				if req.Operation == admissionv1.Update {
					result = &metav1.Status{
						Reason: ExpandVolumeWithSnapshotErrorMessage,
					}
				} else if req.Operation == admissionv1.Delete {
					result = &metav1.Status{
						Reason: DeleteVolumeWithSnapshotErrorMessage,
					}
				}
			} else {
				// Determine the state of the linked clone annotation on the old PVC
				oldPVCHasLinkedCloneAnn := metav1.HasAnnotation(oldPVC.ObjectMeta, common.AttributeIsLinkedClone)
				oldPVCLinkedCloneIsFalse := oldPVCHasLinkedCloneAnn && oldPVC.Annotations[common.AnnKeyLinkedClone] == "false"

				// Determine the state of the linked clone annotation on the new PVC
				newPVCHasLinkedCloneAnn := metav1.HasAnnotation(newPVC.ObjectMeta, common.AttributeIsLinkedClone)
				newPVCLinkedCloneIsTrue := newPVCHasLinkedCloneAnn && newPVC.Annotations[common.AnnKeyLinkedClone] == "true"

				if !oldPVCHasLinkedCloneAnn && newPVCHasLinkedCloneAnn {
					// Scenario 1: Adding the linked clone annotation where it didn't exist before
					allowed = false
					result = &metav1.Status{
						Reason: UpdateLinkedCloneVolumeAnnErrorMessage,
					}
				} else if oldPVCLinkedCloneIsFalse && newPVCLinkedCloneIsTrue {
					// Scenario 2: Changing the linked clone annotation from "false" to "true"
					allowed = false
					result = &metav1.Status{
						Reason: UpdateLinkedCloneVolumeAnnErrorMessage,
					}
				}
			}
		}
		// VolumeAttributesClass change gate: a VAC change on the guest PVC is proxied to the
		// supervisor PVC (see pvCSI ControllerModifyVolume), where it is only honored if the
		// cluster serves the VolumeAttributesClass API. Deny it here so the failure surfaces
		// immediately instead of later, asynchronously, on the supervisor side.
		if req.Operation == admissionv1.Update && allowed {
			if vacChanged, oldVAC, newVAC := detectVACChange(oldPVC, newPVC); vacChanged {
				if !featureIsVACPolicyMutabilityEnabled {
					allowed = false
					result = &metav1.Status{
						Reason: VACChangeFeatureDisabledErrorMessage,
					}
				} else if served, err := isVolumeAttributesClassServed(ctx); err != nil {
					allowed = false
					result = &metav1.Status{
						Reason: metav1.StatusReason(fmt.Sprintf(
							"cannot verify that the VolumeAttributesClass API is served: %v", err)),
					}
				} else if !served {
					allowed = false
					result = &metav1.Status{
						Reason: VACChangeAPINotServedErrorMessage,
					}
				} else {
					log.Infof("VAC change detected for PVC %s/%s: %q -> %q",
						oldPVC.Namespace, oldPVC.Name, oldVAC, newVAC)
				}
			}
		}
	default:
		allowed = false
		log.Errorf("Can't validate resource kind: %q using validatePVC function", req.Kind.Kind)
	}

	// return AdmissionResponse result
	return &admissionv1.AdmissionResponse{
		Allowed: allowed,
		Result:  result,
	}
}

func getPVReclaimPolicyForPVC(ctx context.Context, pvc corev1.PersistentVolumeClaim) (
	corev1.PersistentVolumeReclaimPolicy, error) {
	log := logger.GetLogger(ctx)

	var result corev1.PersistentVolumeReclaimPolicy

	if pvc.Spec.VolumeName == "" {
		return result, logger.LogNewErrorf(log, "No PV is bound to the PVC %s/%s", pvc.Namespace, pvc.Name)
	}

	kubeClient, err := newK8sClient(ctx)
	if err != nil {
		return result, logger.LogNewErrorf(log, "failed to get kube client with error: %v. "+
			"Stopping getting reclaim policy for PVC, %s/%s", err, pvc.Namespace, pvc.Name)
	}

	pv, err := kubeClient.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return result, logger.LogNewErrorf(log, "failed to get PV %v with error: %v. "+
			"Stopping getting reclaim policy for PVC, %s/%s", pvc.Spec.VolumeName, err, pvc.Namespace, pvc.Name)
	}

	return pv.Spec.PersistentVolumeReclaimPolicy, nil
}

func getSnapshotsForPVC(ctx context.Context, ns string, name string) ([]snapshotv1.VolumeSnapshot, error) {
	log := logger.GetLogger(ctx)

	var result []snapshotv1.VolumeSnapshot

	snapshotterClient, err := newSnapshotterClient(ctx)
	if err != nil {
		log.Errorf("failed to get snapshotterClient with error: %v. "+
			"Stopping getting snapshots for PVC, %s/%s", err, ns, name)
		return result, err
	}

	volumeSnapshotList, err := snapshotterClient.SnapshotV1().VolumeSnapshots(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("failed to list VolumeSnapshot with error: %v. "+
			"Stopping getting snapshots for PVC, %s/%s", err, ns, name)
		return result, err
	}

	for _, volumeSnapshot := range volumeSnapshotList.Items {
		if volumeSnapshot.Spec.Source.PersistentVolumeClaimName == nil {
			continue
		}

		pvcName := *volumeSnapshot.Spec.Source.PersistentVolumeClaimName
		if pvcName == name {
			result = append(result, volumeSnapshot)
		}
	}

	return result, nil
}

// validateGuestPVCVACChange denies a VolumeAttributesClass change on a guest PVC that is backed by
// a file volume. Storage policy modification is not supported for file volumes.
//
// This is deliberately guest-only. On the Supervisor the storage quota webhook is the single
// enforcement point for this rule, so the shared validatePVC is left alone. The quota webhook also
// covers the guest indirectly - it rejects the patch pvCSI makes against the Supervisor PVC - but
// only after the guest PVC update has already been accepted, surfacing the failure asynchronously
// through ModifyVolumeStatus. Denying here reports it on the guest PVC update itself.
func validateGuestPVCVACChange(ctx context.Context,
	req *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	log := logger.GetLogger(ctx)
	log.Debugf("validateGuestPVCVACChange called with the request %s/%s", req.Namespace, req.Name)

	allowedResp := func() *admissionv1.AdmissionResponse {
		return &admissionv1.AdmissionResponse{Allowed: true}
	}

	if !featureIsVACPolicyMutabilityEnabled || req.Operation != admissionv1.Update {
		return allowedResp()
	}

	oldPVC := corev1.PersistentVolumeClaim{}
	if err := json.Unmarshal(req.OldObject.Raw, &oldPVC); err != nil {
		log.Errorf("error deserializing old pvc: %v. skipping validation.", err)
		return allowedResp()
	}
	newPVC := corev1.PersistentVolumeClaim{}
	if err := json.Unmarshal(req.Object.Raw, &newPVC); err != nil {
		log.Errorf("error deserializing new pvc: %v. skipping validation.", err)
		return allowedResp()
	}

	vacChanged, oldVAC, newVAC := detectVACChange(oldPVC, newPVC)
	if !vacChanged {
		return allowedResp()
	}

	// featureIsSharedDiskEnabled is never initialized for the guest flavor, so isFileVolume
	// treats every RWX/ROX PVC as a file volume here. That matches pvCSI provisioning, which
	// classifies volumes via common.IsFileVolumeRequest without regard to VolumeMode, i.e. a
	// guest cluster has no RWX raw block volumes.
	if isFileVolume(oldPVC.Spec.AccessModes, getVolumeMode(oldPVC)) {
		log.Errorf("denying VAC change %q -> %q on PVC %s/%s: PVC is backed by a file volume",
			oldVAC, newVAC, oldPVC.Namespace, oldPVC.Name)
		return deniedResp(VACChangeFileVolumeErrorMessage)
	}

	log = log.With("pvc", newPVC.Namespace+"/"+newPVC.Name, "oldVAC", oldVAC, "newVAC", newVAC)
	compatible, err := validateVACCompatibility(ctx, newPVC)
	if err != nil {
		log.Errorf("denying VAC change: compatibility check failed: %v", err)
		return deniedResp(VACChangeCompatibilityCheckFailedErrorMessage)
	}
	if !compatible {
		log.Error("denying VAC change: host local policy restrictions")
		return deniedResp(VACChangeHostLocalErrorMessage)
	}
	return allowedResp()
}

func deniedResp(reason string) *admissionv1.AdmissionResponse {
	return &admissionv1.AdmissionResponse{
		Allowed: false,
		Result:  &metav1.Status{Reason: metav1.StatusReason(reason)},
	}
}

func isVACHostLocal(vac *storagev1.VolumeAttributesClass) bool {
	return vac.GetAnnotations()[hostLocalStorageClassAnn] == "true"
}

func isStorageClassHostLocal(sc *storagev1.StorageClass) bool {
	return sc.GetAnnotations()[hostLocalStorageClassAnn] == "true"
}

// validateVACCompatibility returns true if the current VAC (or StorageClass, if there is no VAC)
// of the PVC and the new VAC are both non host local. Mirrors the Supervisor quota webhook.
func validateVACCompatibility(ctx context.Context, pvc corev1.PersistentVolumeClaim) (bool, error) {
	log := logger.GetLogger(ctx).With("pvc", pvc.Name)
	kubeClient, err := newK8sClient(ctx)
	if err != nil {
		return false, err
	}

	existingPVC, err := kubeClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name,
		metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}

	if existingPVC.Spec.VolumeAttributesClassName != nil {
		// VAC takes precedence over the storage class.
		vac, err := kubeClient.StorageV1().VolumeAttributesClasses().Get(ctx,
			*existingPVC.Spec.VolumeAttributesClassName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		log = log.With("existingVAC", vac.Name)
		if isVACHostLocal(vac) {
			log.Warn("unsupported operation as the policy is host local")
			return false, nil
		}
	} else if existingPVC.Spec.StorageClassName != nil {
		sc, err := kubeClient.StorageV1().StorageClasses().Get(ctx, *existingPVC.Spec.StorageClassName,
			metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		log = log.With("existingSC", sc.Name)
		if isStorageClassHostLocal(sc) {
			log.Warn("unsupported operation as the policy is host local")
			return false, nil
		}
	} else {
		err = fmt.Errorf("PVC doesn't have VolumeAttributesClassName or StorageClassName")
		log.Error(err.Error())
		return false, err
	}

	if pvc.Spec.VolumeAttributesClassName == nil {
		return false, fmt.Errorf("new PVC doesn't have VolumeAttributesClassName")
	}
	newVAC, err := kubeClient.StorageV1().VolumeAttributesClasses().Get(ctx,
		*pvc.Spec.VolumeAttributesClassName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	log = log.With("newVAC", newVAC.Name)
	if isVACHostLocal(newVAC) {
		log.Warn("unsupported operation as the policy is being changed to host local")
		return false, nil
	}
	return true, nil
}

// validateGuestPVCOperation helps validate AdmissionReview requests for PersistentVolumeClaim.
func validateGuestPVCOperation(ctx context.Context, req *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	log := logger.GetLogger(ctx)
	log.Debugf("validateGuestPVCOperation called with the request %s/%s", req.Namespace, req.Name)
	if !featureIsLinkedCloneSupportEnabled {
		return &admissionv1.AdmissionResponse{
			Allowed: true,
		}
	}

	if req.Kind.Kind != "PersistentVolumeClaim" || req.Operation != admissionv1.Create {
		// Skip for non create operations
		return &admissionv1.AdmissionResponse{
			Allowed: true,
		}
	}

	// Unmarshal the object as PVC
	pvc := corev1.PersistentVolumeClaim{}
	err := json.Unmarshal(req.Object.Raw, &pvc)
	if err != nil {
		log.Errorf("error deserializing pvc: %v. failing validation.", err)
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: fmt.Sprintf("Failed to validate PersistentVolumeClaim: the CSI admission webhook "+
					"could not decode the request object: %v", err),
			},
		}
	}
	log.Debugf("validateGuestPVCOperation called with the PVC %s/%s", pvc.Namespace, pvc.Name)

	if _, requested := pvc.Annotations[common.AnnKeyLinkedClone]; !requested {
		return &admissionv1.AdmissionResponse{
			Allowed: true,
		}
	}

	isFileVolumeRequest := slices.Contains(pvc.Spec.AccessModes, corev1.ReadWriteMany) &&
		len(pvc.Spec.AccessModes) == 1

	if isFileVolumeRequest {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: "cannot create a linked clone for a file volume",
			},
		}
	}

	// ValidateLinkedCloneRequest validates the various conditions necessary for a valid linkedclone request.
	// 1. The PVC datasource needs to be of type VolumeSnapshot
	// 2. The svStorageClass parameter in the storageclass associated with the LinkedClone PVC
	//    should match the svStorageClass in the storageclass of the source PVC
	// 3. The size should be the same as the source PVC
	// 4. Should not be a second level LinkedClone
	// 5. VS is not under deletion
	// 6. VS is Ready
	// Note: order does not matter

	dataSource, err := k8sorchestrator.GetPVCDataSource(ctx, &pvc)
	if err != nil {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: fmt.Sprintf("failed to get data source for PVC. error: %v, failing validation.", err),
			},
		}
	}
	// Check if the data source field is set at all.
	if dataSource == nil {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: fmt.Sprintf("Linked clone PVC %s/%s has no data source. Set spec.dataSourceRef to a "+
					"VolumeSnapshot in the same namespace (apiGroup snapshot.storage.k8s.io, kind VolumeSnapshot).",
					pvc.Namespace, pvc.Name),
			},
		}
	}

	// Validate the APIGroup. It should be "snapshot.storage.k8s.io"
	if dataSource.APIVersion != "snapshot.storage.k8s.io" {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: "datasource type is incorrect for linked clone pvc request, expected snapshot.storage.k8s.io",
			},
		}
	}

	// Validate the Kind. It must be "VolumeSnapshot".
	if dataSource.Kind != "VolumeSnapshot" {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: "datasource Kind is incorrect for linked clone request, expected VolumeSnapshot",
			},
		}
	}

	// spec.dataSourceRef.namespace is user-controlled and is not authorized by a
	// ReferenceGrant at this point. Reject cross-namespace sources before reading anything
	// from that namespace, so the error messages below cannot leak its metadata.
	if dataSource.Namespace != pvc.Namespace {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: "linked clone PVC data source must be in the same namespace as the PVC",
			},
		}
	}

	k8sClient, err := newK8sClient(ctx)
	if err != nil {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: fmt.Sprintf("failed to get k8s client when validating linkedclone request"+
					" with error: %v", err),
			},
		}
	}

	snapClient, err := newSnapshotterClient(ctx)
	if err != nil {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: fmt.Sprintf("failed to get snapshotterClient when validating linkedclone request"+
					" with error: %v", err),
			},
		}
	}

	volumeSnapshot, err := snapClient.SnapshotV1().VolumeSnapshots(dataSource.Namespace).Get(ctx, dataSource.Name,
		metav1.GetOptions{})
	if err != nil {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: fmt.Sprintf("error getting snapshot %s/%s from api server when validating linked clone "+
					"request, error: %v", dataSource.Namespace, dataSource.Name, err),
			},
		}
	}

	if volumeSnapshot.ObjectMeta.DeletionTimestamp != nil {
		errMsg := fmt.Sprintf("Cannot create linked clone PVC %s/%s: source VolumeSnapshot %s/%s is being deleted. "+
			"Choose a different VolumeSnapshot.", pvc.Namespace, pvc.Name, dataSource.Namespace, dataSource.Name)
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: errMsg,
			},
		}
	}

	// Validate that the VolumeSnapshot is Ready
	if volumeSnapshot.Status == nil {
		errMsg := fmt.Sprintf("VolumeSnapshot %s/%s has no status yet, so a linked clone cannot be created from it. "+
			"Wait until the VolumeSnapshot reports readyToUse=true (kubectl get volumesnapshot %s -n %s) and retry.",
			volumeSnapshot.Namespace, volumeSnapshot.Name, volumeSnapshot.Name, volumeSnapshot.Namespace)
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: errMsg,
			},
		}
	}

	// Validate that ReadyToUse is set
	if volumeSnapshot.Status != nil && volumeSnapshot.Status.ReadyToUse == nil {
		errMsg := fmt.Sprintf("VolumeSnapshot %s/%s has not reported status.readyToUse yet. "+
			"Wait until it is ready (kubectl get volumesnapshot %s -n %s) and retry.",
			volumeSnapshot.Namespace, volumeSnapshot.Name, volumeSnapshot.Name, volumeSnapshot.Namespace)
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: errMsg,
			},
		}
	}

	// Check if the VolumeSnapshot is ready
	if !*volumeSnapshot.Status.ReadyToUse {
		errMsg := fmt.Sprintf("VolumeSnapshot %s/%s is not ready to use (status.readyToUse=false). "+
			"Check status.error with kubectl describe volumesnapshot %s -n %s, wait until it is ready, then retry.",
			volumeSnapshot.Namespace, volumeSnapshot.Name, volumeSnapshot.Name, volumeSnapshot.Namespace)
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Message: errMsg,
			},
		}
	}

	// Retrieve the source PVC from the VolumeSnapshot
	sourcePVCName := volumeSnapshot.Spec.Source.PersistentVolumeClaimName
	// If the VolumeSnapshot is statically provisioned, we don't need to
	// validate based on the source PVC.
	if sourcePVCName != nil {
		sourcePVC, err := k8sClient.CoreV1().PersistentVolumeClaims(volumeSnapshot.Namespace).Get(ctx, *sourcePVCName,
			metav1.GetOptions{})
		if err != nil {
			errMsg := fmt.Sprintf("error getting source PVC %v/%v from api server: %v",
				volumeSnapshot.Namespace, *sourcePVCName, err)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}
		// The svStorageClass parameter in the storageclass associated with the LinkedClone PVC
		// should be the same as the svStorageClass in the storageclass of the source PVC
		sourcePVCStorageClassName := sourcePVC.Spec.StorageClassName
		linkedClonePVCStorageClassName := pvc.Spec.StorageClassName

		// Validate source PVC StorageClass
		if sourcePVCStorageClassName == nil {
			errMsg := "source PVC does not have a StorageClass specified, " +
				"please specify a StorageClass for linked clone creation"
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}
		if *sourcePVCStorageClassName == "" {
			errMsg := fmt.Sprintf("Source PVC %s/%s has an empty StorageClass name, so a linked clone cannot be "+
				"validated", sourcePVC.Namespace, sourcePVC.Name)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}

		// Validate LinkedClone PVC StorageClass
		if linkedClonePVCStorageClassName == nil {
			errMsg := "LinkedClone PVC does not have a StorageClass specified, " +
				"please specify a StorageClass for linked clone creation"
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}
		if *linkedClonePVCStorageClassName == "" {
			errMsg := fmt.Sprintf("LinkedClone PVC %s/%s has an empty StorageClass name. Set spec.storageClassName "+
				"to a StorageClass with the same svStorageClass as the source PVC.", pvc.Namespace, pvc.Name)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}

		// Retrieve the StorageClass objects
		sourceStorageClass, err := k8sClient.StorageV1().StorageClasses().Get(ctx, *sourcePVCStorageClassName,
			metav1.GetOptions{})
		if err != nil {
			errMsg := fmt.Sprintf("error getting source PVC StorageClass %s from api server: %v",
				*sourcePVCStorageClassName, err)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}

		linkedCloneStorageClass, err := k8sClient.StorageV1().StorageClasses().Get(ctx, *linkedClonePVCStorageClassName,
			metav1.GetOptions{})
		if err != nil {
			errMsg := fmt.Sprintf("error getting LinkedClone PVC StorageClass %s from api server: %v",
				*linkedClonePVCStorageClassName, err)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}

		// Extract svStorageClass from StorageClass parameters (case-insensitive lookup)
		var sourceSvStorageClass string
		var sourceHasSvStorageClass bool
		for param, value := range sourceStorageClass.Parameters {
			if strings.ToLower(param) == common.AttributeSupervisorStorageClass {
				sourceSvStorageClass = value
				sourceHasSvStorageClass = true
				break
			}
		}

		var linkedCloneSvStorageClass string
		var linkedCloneHasSvStorageClass bool
		for param, value := range linkedCloneStorageClass.Parameters {
			if strings.ToLower(param) == common.AttributeSupervisorStorageClass {
				linkedCloneSvStorageClass = value
				linkedCloneHasSvStorageClass = true
				break
			}
		}

		// Both storage classes must have svStorageClass parameter
		if !sourceHasSvStorageClass {
			errMsg := fmt.Sprintf("source PVC StorageClass %s does not have %s parameter",
				*sourcePVCStorageClassName, common.AttributeSupervisorStorageClass)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}

		if !linkedCloneHasSvStorageClass {
			errMsg := fmt.Sprintf("LinkedClone PVC StorageClass %s does not have %s parameter",
				*linkedClonePVCStorageClassName, common.AttributeSupervisorStorageClass)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}

		// Compare svStorageClass values
		if sourceSvStorageClass != linkedCloneSvStorageClass {
			errMsg := fmt.Sprintf("StorageClass svStorageClass mismatch, Namespace: %s, "+
				"LinkedClone StorageClass: %s (svStorageClass: %s), "+
				"source PVC StorageClass: %s (svStorageClass: %s)",
				sourcePVC.Namespace, *linkedClonePVCStorageClassName, linkedCloneSvStorageClass,
				*sourcePVCStorageClassName, sourceSvStorageClass)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}

		// the size should be same
		sourcePVCSize, ok1 := sourcePVC.Spec.Resources.Requests[corev1.ResourceStorage]
		linkedClonePVCSize, ok2 := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		if !ok1 {
			errMsg := fmt.Sprintf("source PVC %s/%s does not have a storage request defined",
				sourcePVC.Namespace, sourcePVC.Name)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}
		if !ok2 {
			errMsg := fmt.Sprintf("linkedClone PVC %s/%s does not have a storage request defined",
				pvc.Namespace, pvc.Name)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}
		szResult := sourcePVCSize.Cmp(linkedClonePVCSize)
		if szResult != 0 {
			errMsg := fmt.Sprintf("Linked clone PVC size (%s) must equal source PVC size (%s). Set "+
				"spec.resources.requests.storage on the linked clone PVC to the source size.",
				linkedClonePVCSize.String(), sourcePVCSize.String())
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}

		// A source can still be a linked clone after losing its request annotation.
		linked, err := isGuestLinkedClone(ctx, k8sClient, sourcePVC)
		if err != nil {
			return denyCloneOperation(err.Error())
		}
		if linked {
			errMsg := fmt.Sprintf("cannot create a LinkedClone "+
				"from a VolumeSnapshot %s/%s that is created from another LinkedClone %s/%s",
				volumeSnapshot.Namespace, volumeSnapshot.Name, sourcePVC.Namespace, sourcePVC.Name)
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Message: errMsg,
				},
			}
		}
	}
	// return AdmissionResponse result
	return &admissionv1.AdmissionResponse{
		Allowed: true,
	}
}

func denyCloneOperation(reason string) *admissionv1.AdmissionResponse {
	return &admissionv1.AdmissionResponse{
		Allowed: false,
		Result:  &metav1.Status{Reason: metav1.StatusReason(reason), Message: reason},
	}
}

// The immutable PV source identifies a linked clone even if an older webhook
// allowed removal of the request annotation. A historical fallback retains that
// source, so only accept it after full sync has reconciled both records.
func isGuestLinkedClone(ctx context.Context, client clientset.Interface,
	pvc *corev1.PersistentVolumeClaim) (bool, error) {
	_, requested := pvc.Annotations[common.AnnKeyLinkedClone]
	if pvc.Spec.VolumeName == "" {
		return requested, nil
	}
	if client == nil {
		var err error
		client, err = newK8sClient(ctx)
		if err != nil {
			return false, fmt.Errorf("cannot verify guest PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
		}
	}
	pv, err := client.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("cannot verify guest PV %s: %w", pvc.Spec.VolumeName, err)
	}
	sourceKey := common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csitypes.Name {
		return requested, nil
	}
	_, linked := pv.Spec.CSI.VolumeAttributes[sourceKey]
	if !requested && !linked {
		return false, nil
	}
	if !common.IsBoundGuestClonePV(pvc, pv) {
		return false, fmt.Errorf("cannot verify binding of guest PVC %s/%s to PV %s", pvc.Namespace, pvc.Name, pv.Name)
	}
	_, protected := pv.Labels[sourceKey]
	verifiedFallback := !protected && common.IsLinkedCloneFallback(pvc) &&
		pv.Annotations[common.AnnKeyLinkedCloneFallback] == "true"
	return linked && !verifiedFallback, nil
}
