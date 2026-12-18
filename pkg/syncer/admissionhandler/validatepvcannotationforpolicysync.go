package admissionhandler

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

const supervisorCSIControllerUsername = CSIServiceAccountPrefix + "vsphere-csi-controller"

// validatePVCMetadataForPolicySync reserves the hint, pending label, and sweep
// annotations for the Supervisor CSI controller. A pvCSI service account in the
// PVC namespace may also report a result. Reserve these keys even while policy
// sync is disabled, since the metadata persists across capability changes.
// Omit them from exported PVCs before restoring a claim. A new PVC must not
// inherit a previous claim's sweep attribution or pending work.
func validatePVCMetadataForPolicySync(req admission.Request) admission.Response {
	username := req.UserInfo.Username
	if username == supervisorCSIControllerUsername ||
		(req.Operation != admissionv1.Create && req.Operation != admissionv1.Update) {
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

	denyChange := func(key string) admission.Response {
		return admission.Denied(fmt.Sprintf("PVC policy sync metadata %q cannot be changed by user %q", key, username))
	}
	for _, key := range []string{common.AnnPolicySyncTarget, common.AnnVolumePolicySync, common.AnnVolumePolicySyncUID} {
		if policySyncMetadataChanged(oldPVC.Annotations, newPVC.Annotations, key) {
			return denyChange(key)
		}
	}
	if policySyncMetadataChanged(oldPVC.Labels, newPVC.Labels, common.LabelPolicySyncPending) {
		return denyChange(common.LabelPolicySyncPending)
	}
	if policySyncMetadataChanged(oldPVC.Annotations, newPVC.Annotations, common.AnnPolicySyncResult) &&
		!isPolicySyncResultWriter(username, req.Namespace) {
		return denyChange(common.AnnPolicySyncResult)
	}
	return admission.Allowed("")
}

func policySyncMetadataChanged(oldMetadata, newMetadata map[string]string, key string) bool {
	oldValue, oldExists := oldMetadata[key]
	newValue, newExists := newMetadata[key]
	return oldExists != newExists || oldValue != newValue
}

func isPolicySyncResultWriter(username, namespace string) bool {
	if namespace == "" {
		return false
	}
	account, matchesNamespace := strings.CutPrefix(username, "system:serviceaccount:"+namespace+":")
	clusterName, hasSuffix := strings.CutSuffix(account, "-pvcsi")
	return matchesNamespace && hasSuffix && clusterName != "" && !strings.Contains(account, ":")
}
