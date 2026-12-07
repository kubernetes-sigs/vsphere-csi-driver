package admissionhandler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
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
		allErrs          field.ErrorList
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
			// The VolumeAttributesClass doesn't exist yet, so its policy is unknown. Only the
			// StorageClass can vouch for the annotation; name the VolumeAttributesClass too if
			// it doesn't.
			allErrs = append(allErrs, field.NotFound(vacPath, vacName))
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
		return append(field.ErrorList{field.Invalid(
			encClassNamePath,
			encClassName,
			"requires spec.storageClassName specify an encryption storage class")}, allErrs...)
	}

	return nil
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
