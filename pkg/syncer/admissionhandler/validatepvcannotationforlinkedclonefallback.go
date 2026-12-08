package admissionhandler

import (
	"context"
	"encoding/json"
	"fmt"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// validatePVCAnnotationForLinkedCloneFallback reserves the PVC annotation common.AnnKeyLinkedCloneFallback for CSI.
//
// CSI sets the annotation when it creates a full clone for a PVC that asks for a linked clone, and CreateVolume
// retries, full sync and pvCSI trust it. If anyone else could set, change or remove it, they could bypass the feature
// state that gates the fallback, or make a retry record the full clone as a linked clone.
//
// It is always on: a PVC that fell back before the feature state was switched off still holds a full clone.
func validatePVCAnnotationForLinkedCloneFallback(ctx context.Context, request admission.Request) admission.Response {
	log := logger.GetLogger(ctx)
	username := request.UserInfo.Username
	if request.Operation == admissionv1.Delete || validateCSIServiceAccount(username) {
		return admission.Allowed("")
	}

	newPVC := corev1.PersistentVolumeClaim{}
	if err := json.Unmarshal(request.Object.Raw, &newPVC); err != nil {
		log.Warnf("skipped validation of the linked clone fallback annotation of PVC %s/%s: failed to deserialize "+
			"the new object. Error: %v", request.Namespace, request.Name, err)
		return admission.Allowed("")
	}
	newValue, newOk := newPVC.Annotations[common.AnnKeyLinkedCloneFallback]

	switch request.Operation {
	case admissionv1.Create:
		if newOk {
			return admission.Denied(fmt.Sprintf(NonCreatablePVCAnnotation, common.AnnKeyLinkedCloneFallback, username))
		}
	case admissionv1.Update:
		oldPVC := corev1.PersistentVolumeClaim{}
		if err := json.Unmarshal(request.OldObject.Raw, &oldPVC); err != nil {
			log.Warnf("skipped validation of the linked clone fallback annotation of PVC %s/%s: failed to "+
				"deserialize the old object. Error: %v", request.Namespace, request.Name, err)
			return admission.Allowed("")
		}
		oldValue, oldOk := oldPVC.Annotations[common.AnnKeyLinkedCloneFallback]
		// Adding, removing and changing the annotation are all denied. Other updates go through.
		if oldOk != newOk || oldValue != newValue {
			return admission.Denied(fmt.Sprintf(NonUpdatablePVCAnnotation, common.AnnKeyLinkedCloneFallback, username))
		}
	}
	return admission.Allowed("")
}
