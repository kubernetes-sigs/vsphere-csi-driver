package admissionhandler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/k8sorchestrator"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

func validatePVCRequestForCrypto(
	ctx context.Context,
	cryptoClient crypto.Client,
	request admission.Request) admission.Response {

	if request.Operation != admissionv1.Create && request.Operation != admissionv1.Update {
		return admission.Allowed("")
	}

	log := logger.GetLogger(ctx)

	newPVC := &corev1.PersistentVolumeClaim{}
	if err := json.Unmarshal(request.Object.Raw, newPVC); err != nil {
		log.Errorf("error unmarshalling pvc: %v", err)
		reason := "skipped validation when failed to deserialize PVC from new request object"
		log.Warn(reason)
		return admission.Allowed(reason)
	}

	var fieldErrs field.ErrorList
	if request.Operation == admissionv1.Create {
		fieldErrs = validatePVCCreateCrypto(ctx, cryptoClient, newPVC)
	} else {
		oldPVC := &corev1.PersistentVolumeClaim{}
		if err := json.Unmarshal(request.OldObject.Raw, oldPVC); err != nil {
			log.Errorf("error unmarshalling old pvc: %v", err)
			reason := "skipped validation when failed to deserialize PVC from old request object"
			log.Warn(reason)
			return admission.Allowed(reason)
		}
		// Adding or changing the EncryptionClass annotation on an existing PVC is not validated.
		// The storage policy of a volume can change after it is provisioned, so the annotation
		// may name the EncryptionClass to use once a policy that supports encryption takes
		// effect, e.g. before a StoragePolicyChange moves the PVC to such a policy. Until then
		// the BYOK PVC controller ignores it.
		//
		// Only a switch to a different VolumeAttributesClass is validated, so that unrelated
		// updates (e.g. finalizer or label changes) on existing PVCs are not blocked.
		if featureIsVACPolicyMutabilityEnabled && isVACChanged(oldPVC, newPVC) {
			fieldErrs = validatePVCVACChangeCrypto(ctx, cryptoClient, newPVC)
		}
	}

	validationErrs := make([]string, 0, len(fieldErrs))
	for _, fieldErr := range fieldErrs {
		validationErrs = append(validationErrs, fieldErr.Error())
	}

	// The existence of validation errors means the request is denied.
	if len(fieldErrs) > 0 {
		reason := strings.Join(validationErrs, ", ")
		return admission.Response{
			AdmissionResponse: admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Reason: metav1.StatusReason(reason),
					Code:   http.StatusUnprocessableEntity,
				},
			},
		}
	}

	return admission.Allowed("")
}

// validatePVCCreateCrypto verifies that a new PVC with an EncryptionClass annotation is
// provisioned with a storage policy that supports encryption. CreateVolume passes the
// EncryptionClass's key to CNS along with the policy of the requested VolumeAttributesClass,
// if any, in place of the StorageClass's, so that is the policy validated.
func validatePVCCreateCrypto(
	ctx context.Context,
	cryptoClient crypto.Client,
	pvc *corev1.PersistentVolumeClaim) field.ErrorList {

	if pvc.Spec.StorageClassName == nil {
		return nil
	}

	encClassName := crypto.GetEncryptionClassNameForPVC(pvc)
	if encClassName == "" {
		return nil
	}

	var (
		encClassNamePath = field.NewPath("annotations", crypto.PVCEncryptionClassAnnotationName)
		vacPath          = field.NewPath("spec", "volumeAttributesClassName")
	)

	// An empty name explicitly requests no VolumeAttributesClass.
	if vacName := ptr.Deref(pvc.Spec.VolumeAttributesClassName, ""); featureIsVACPolicyMutabilityEnabled &&
		vacName != "" {
		ok, _, err := crypto.IsEncryptedVAC(ctx, cryptoClient, cryptoClient, vacName)
		switch {
		case meta.IsNoMatchError(err):
			// Clusters older than 1.34 don't serve the VolumeAttributesClass v1 API; keep the
			// StorageClass-only behavior there.
		case apierrors.IsNotFound(err):
			// The VolumeAttributesClass doesn't exist yet, so the policy the volume will be
			// provisioned with is unknown. The StorageClass can't vouch for the annotation:
			// CreateVolume uses the VolumeAttributesClass's policy once it is created.
			return field.ErrorList{field.NotFound(vacPath, vacName)}
		case err != nil:
			return field.ErrorList{field.InternalError(vacPath, err)}
		case !ok:
			return field.ErrorList{invalidVACForEncryptionClass(vacPath, vacName, encClassName)}
		default:
			return nil
		}
	}

	ok, _, err := cryptoClient.IsEncryptedStorageClass(ctx, *pvc.Spec.StorageClassName)
	switch {
	case err != nil:
		return field.ErrorList{field.InternalError(encClassNamePath, err)}
	case !ok:
		return field.ErrorList{field.Invalid(
			encClassNamePath,
			encClassName,
			"requires spec.storageClassName specify an encryption storage class")}
	}

	return nil
}

// validateLinkedCloneCrypto denies a linked clone whose storage policy doesn't support
// encryption when the policy of its source PVC does. A linked clone may use a different
// StorageClass than its source, so without this check an encrypted volume could be linked
// cloned into an unencrypted one.
//
// The policy is checked when the PVC is created, and again when its VolumeAttributesClass
// changes before it is bound: CreateVolume provisions the volume with the policy of the
// VolumeAttributesClass the PVC has at that time. Once the PVC is bound, a change of the
// VolumeAttributesClass modifies the existing volume and is not checked here.
func validateLinkedCloneCrypto(
	ctx context.Context,
	cryptoClient crypto.Client,
	coCommonInterface commonco.COCommonInterface,
	request admission.Request) admission.Response {

	if !featureIsLinkedCloneSupportEnabled ||
		(request.Operation != admissionv1.Create && request.Operation != admissionv1.Update) {
		return admission.Allowed("")
	}
	// The VolumeAttributesClass can't change the policy a volume is provisioned with when
	// VolumeAttributesClass-based storage policy mutability is disabled.
	if request.Operation == admissionv1.Update && !featureIsVACPolicyMutabilityEnabled {
		return admission.Allowed("")
	}

	log := logger.GetLogger(ctx)

	pvc := &corev1.PersistentVolumeClaim{}
	if err := json.Unmarshal(request.Object.Raw, pvc); err != nil {
		log.Errorf("error unmarshalling pvc: %v", err)
		return admission.Allowed("skipped validation when failed to deserialize PVC from new request object")
	}
	if pvc.Annotations[common.AnnKeyLinkedClone] != "true" {
		return admission.Allowed("")
	}

	if request.Operation == admissionv1.Update {
		oldPVC := &corev1.PersistentVolumeClaim{}
		if err := json.Unmarshal(request.OldObject.Raw, oldPVC); err != nil {
			log.Errorf("error unmarshalling old pvc: %v", err)
			return admission.Allowed("skipped validation when failed to deserialize PVC from old request object")
		}
		if oldPVC.Spec.VolumeName != "" || !isVACChanged(oldPVC, pvc) {
			return admission.Allowed("")
		}
	}

	dataSource, err := k8sorchestrator.GetPVCDataSource(ctx, pvc)
	if err != nil {
		return admission.Denied("failed to retrieve the PVC data source. err: " + err.Error())
	}
	// The mutating webhook denies a VolumeSnapshot data source in another namespace.
	if dataSource == nil || dataSource.Kind != "VolumeSnapshot" || dataSource.Namespace != pvc.Namespace {
		return admission.Allowed("")
	}

	sourcePVC, err := coCommonInterface.GetVolumeSnapshotPVCSource(ctx, dataSource.Namespace, dataSource.Name)
	if err != nil {
		return admission.Denied("failed to retrieve the linked clone source PVC. err: " + err.Error())
	}
	sourceEncrypted, err := isEncryptedStoragePolicyForSourcePVC(ctx, cryptoClient, sourcePVC)
	if err != nil {
		return admission.Denied(fmt.Sprintf("failed to check encryption of the storage policy of source PVC %s/%s. "+
			"err: %v", sourcePVC.Namespace, sourcePVC.Name, err))
	}
	if !sourceEncrypted {
		return admission.Allowed("")
	}

	encrypted, err := isEncryptedStoragePolicyForNewPVC(ctx, cryptoClient, pvc)
	if err != nil {
		return admission.Denied(fmt.Sprintf("failed to check encryption of the storage policy of linked clone "+
			"PVC %s/%s. err: %v", pvc.Namespace, pvc.Name, err))
	}
	if !encrypted {
		return admission.Denied(fmt.Sprintf("linked clone PVC %s/%s must use an encryption storage policy, "+
			"since the storage policy of source PVC %s supports encryption",
			pvc.Namespace, pvc.Name, sourcePVC.Name))
	}
	return admission.Allowed("")
}

// isEncryptedStoragePolicyForSourcePVC returns true if the storage policy currently backing the
// volume of a linked clone's source PVC supports encryption. It returns an error when that
// can't be determined:
//   - A change of the source PVC's VolumeAttributesClass is not settled. CNS may already have
//     applied the requested policy, while the PVC still reports the previous one.
//   - The policy comes from the source PVC's StorageClass, and the StorageClass no longer
//     exists. Deleting a StorageClass leaves its PVCs and snapshots in place, and a missing
//     StorageClass would otherwise be reported as not encrypted.
func isEncryptedStoragePolicyForSourcePVC(
	ctx context.Context,
	cryptoClient crypto.Client,
	sourcePVC *corev1.PersistentVolumeClaim) (bool, error) {

	if featureIsVACPolicyMutabilityEnabled && crypto.IsVACChangePending(sourcePVC) {
		return false, fmt.Errorf("the storage policy change of the PVC to VolumeAttributesClass %q has not "+
			"completed; retry once it completes", ptr.Deref(sourcePVC.Spec.VolumeAttributesClassName, ""))
	}

	encrypted, _, policySource, err := crypto.IsEncryptedStoragePolicyForPVC(ctx, cryptoClient, cryptoClient,
		sourcePVC, featureIsVACPolicyMutabilityEnabled)
	if err != nil || encrypted ||
		policySource != crypto.StoragePolicySourceStorageClass || sourcePVC.Spec.StorageClassName == nil {
		return encrypted, err
	}

	scName := *sourcePVC.Spec.StorageClassName
	if err := cryptoClient.Get(ctx, ctrlclient.ObjectKey{Name: scName}, &storagev1.StorageClass{}); err != nil {
		if apierrors.IsNotFound(err) {
			return false, fmt.Errorf("StorageClass %q of the PVC no longer exists, so whether its storage "+
				"policy supports encryption can't be determined; create a full clone from the snapshot "+
				"instead", scName)
		}
		return false, err
	}
	return false, nil
}

// isEncryptedStoragePolicyForNewPVC returns true if the storage policy a new PVC will be
// provisioned with supports encryption: the policy of the requested VolumeAttributesClass,
// if any, otherwise the StorageClass's.
func isEncryptedStoragePolicyForNewPVC(
	ctx context.Context,
	cryptoClient crypto.Client,
	pvc *corev1.PersistentVolumeClaim) (bool, error) {

	// An empty name explicitly requests no VolumeAttributesClass.
	if vacName := ptr.Deref(pvc.Spec.VolumeAttributesClassName, ""); featureIsVACPolicyMutabilityEnabled &&
		vacName != "" {
		encrypted, _, err := crypto.IsEncryptedVAC(ctx, cryptoClient, cryptoClient, vacName)
		if !meta.IsNoMatchError(err) {
			return encrypted, err
		}
		// Clusters older than 1.34 don't serve the VolumeAttributesClass v1 API.
	}

	if pvc.Spec.StorageClassName == nil {
		return false, nil
	}
	encrypted, _, err := cryptoClient.IsEncryptedStorageClass(ctx, *pvc.Spec.StorageClassName)
	return encrypted, err
}

// isVACChanged returns true if newPVC references a VolumeAttributesClass that differs from
// the one referenced by oldPVC.
func isVACChanged(oldPVC, newPVC *corev1.PersistentVolumeClaim) bool {
	if newPVC.Spec.VolumeAttributesClassName == nil {
		return false
	}
	return oldPVC.Spec.VolumeAttributesClassName == nil ||
		*oldPVC.Spec.VolumeAttributesClassName != *newPVC.Spec.VolumeAttributesClassName
}

// validatePVCVACChangeCrypto verifies that a PVC with an EncryptionClass annotation whose
// volume is backed by a storage policy that supports encryption is not switched to a
// VolumeAttributesClass whose policy doesn't. A PVC whose current policy doesn't support
// encryption may be switched freely, since its annotation has no effect yet; this includes
// going back to the previous VolumeAttributesClass after a change was rejected as Infeasible.
func validatePVCVACChangeCrypto(
	ctx context.Context,
	cryptoClient crypto.Client,
	pvc *corev1.PersistentVolumeClaim) field.ErrorList {

	encClassName := crypto.GetEncryptionClassNameForPVC(pvc)
	if encClassName == "" {
		return nil
	}

	// An empty name explicitly requests no VolumeAttributesClass.
	vacName := *pvc.Spec.VolumeAttributesClassName
	if vacName == "" {
		return nil
	}
	vacPath := field.NewPath("spec", "volumeAttributesClassName")

	ok, _, err := crypto.IsEncryptedVAC(ctx, cryptoClient, cryptoClient, vacName)
	switch {
	case meta.IsNoMatchError(err) || apierrors.IsNotFound(err):
		// The VolumeAttributesClass v1 API isn't served, or the VolumeAttributesClass doesn't
		// exist yet; Kubernetes allows referencing one before it is created, and the
		// ModifyVolume stays pending until it is.
		return nil
	case err != nil:
		return field.ErrorList{field.InternalError(vacPath, err)}
	case ok:
		return nil
	}

	// The requested policy doesn't support encryption. Deny it only if the policy currently
	// backing the volume does: the policy of status.currentVolumeAttributesClassName if set,
	// otherwise the StorageClass's, consistent with the BYOK PVC controller.
	encrypted, _, _, err := crypto.IsEncryptedStoragePolicyForPVC(ctx, cryptoClient, cryptoClient, pvc, true)
	switch {
	case apierrors.IsNotFound(err):
		// The VolumeAttributesClass backing the volume no longer exists, so there is no policy
		// to compare against. The BYOK PVC controller doesn't encrypt such a volume either.
		return nil
	case err != nil:
		return field.ErrorList{field.InternalError(vacPath, err)}
	case encrypted:
		return field.ErrorList{invalidVACForEncryptionClass(vacPath, vacName, encClassName)}
	}

	return nil
}

func invalidVACForEncryptionClass(vacPath *field.Path, vacName, encClassName string) *field.Error {
	return field.Invalid(
		vacPath,
		vacName,
		fmt.Sprintf("must specify an encryption storage policy while annotation %s is set to %q",
			crypto.PVCEncryptionClassAnnotationName, encClassName))
}
