package admissionhandler

import (
	"encoding/json"
	"fmt"
	"net/http"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

const supervisorCSIControllerUsername = CSIServiceAccountPrefix + "vsphere-csi-controller"

var policySyncAnnotations = [...]string{
	common.AnnPolicySyncTarget, common.AnnVolumePolicySync, common.AnnVolumePolicySyncUID, common.AnnPolicySyncResult,
}

// A restored PVC must not inherit sweep attribution or pending work from the original claim.
func stripPolicySyncMetadata(meta *metav1.ObjectMeta) bool {
	annotations, labels := len(meta.Annotations), len(meta.Labels)
	for _, key := range policySyncAnnotations {
		delete(meta.Annotations, key)
	}
	delete(meta.Labels, common.LabelPolicySyncPending)
	return len(meta.Annotations) != annotations || len(meta.Labels) != labels
}

// validateSupervisorPVCMetadata reserves policy sync metadata for the Supervisor
// CSI controller until guest writers can be authorized against the owning VKS
// cluster. Check CREATE even after mutation in case another webhook adds a key.
func validateSupervisorPVCMetadata(req admission.Request) admission.Response {
	if req.Operation != admissionv1.Create && req.Operation != admissionv1.Update {
		return admission.Allowed("")
	}

	var oldPVC, newPVC metav1.PartialObjectMetadata
	if err := json.Unmarshal(req.Object.Raw, &newPVC); err != nil {
		return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode PVC: %w", err))
	}
	if req.Operation == admissionv1.Update {
		if err := json.Unmarshal(req.OldObject.Raw, &oldPVC); err != nil {
			return admission.Errored(http.StatusBadRequest, fmt.Errorf("decode previous PVC: %w", err))
		}
	}

	// The linked clone request is set on the main resource at creation.
	if req.SubResource == "status" &&
		pvcMetadataChanged(oldPVC.Annotations, newPVC.Annotations, common.AnnKeyLinkedClone) {
		return admission.Denied(fmt.Sprintf("PVC annotation %q cannot be changed through the status subresource",
			common.AnnKeyLinkedClone))
	}
	if req.UserInfo.Username == supervisorCSIControllerUsername {
		return admission.Allowed("")
	}

	denyChange := func(key string) admission.Response {
		return admission.Denied(fmt.Sprintf("PVC policy sync metadata %q cannot be changed by user %q", key,
			req.UserInfo.Username))
	}
	for _, key := range policySyncAnnotations {
		if pvcMetadataChanged(oldPVC.Annotations, newPVC.Annotations, key) {
			return denyChange(key)
		}
	}
	if pvcMetadataChanged(oldPVC.Labels, newPVC.Labels, common.LabelPolicySyncPending) {
		return denyChange(common.LabelPolicySyncPending)
	}
	return admission.Allowed("")
}

func pvcMetadataChanged(oldMetadata, newMetadata map[string]string, key string) bool {
	oldValue, oldExists := oldMetadata[key]
	newValue, newExists := newMetadata[key]
	return oldExists != newExists || oldValue != newValue
}
