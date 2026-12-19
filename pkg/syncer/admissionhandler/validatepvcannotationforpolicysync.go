/*
Copyright 2026 The Kubernetes Authors.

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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	policysync "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	syncrequest "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/policysync"
)

const supervisorCSIControllerUsername = CSIServiceAccountPrefix + "vsphere-csi-controller"

var supervisorPolicySyncAnnotations = [...]string{
	common.AnnPolicySyncTarget, common.AnnVolumePolicySync, common.AnnVolumePolicySyncUID,
}

// A restored PVC must not inherit sweep attribution or pending work from the original claim.
func stripPolicySyncMetadata(meta *metav1.ObjectMeta) bool {
	annotations, labels := len(meta.Annotations), len(meta.Labels)
	for _, key := range supervisorPolicySyncAnnotations {
		delete(meta.Annotations, key)
	}
	delete(meta.Annotations, common.AnnPolicySyncGuestIntent)
	delete(meta.Annotations, common.AnnPolicySyncResult)
	delete(meta.Labels, common.LabelPolicySyncPending)
	return len(meta.Annotations) != annotations || len(meta.Labels) != labels
}

// validatePVCMetadataForPolicySync reserves the hint, pending label, and sweep
// annotations for the Supervisor CSI controller. Only the owning pvCSI can
// record an intent or report a result. Reserve these keys even while policy
// sync is disabled, since the metadata persists across capability changes.
// Check CREATE even after mutation in case another webhook adds a key.
func validatePVCMetadataForPolicySync(ctx context.Context, reader client.Reader,
	req admission.Request) admission.Response {
	username := req.UserInfo.Username
	if req.Operation != admissionv1.Create && req.Operation != admissionv1.Update {
		return admission.Allowed("")
	}

	var oldPVC, newPVC corev1.PersistentVolumeClaim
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
	intentChanged := policySyncMetadataChanged(oldPVC.Annotations, newPVC.Annotations, common.AnnPolicySyncGuestIntent)
	if username == supervisorCSIControllerUsername {
		// Retire the intent only with its hint. Removing it alone reopens the
		// original guest patch after a lost result and a tenant revert.
		_, retained := newPVC.Annotations[common.AnnPolicySyncGuestIntent]
		if intentChanged && (retained || req.SubResource != "" ||
			oldPVC.Annotations[common.AnnPolicySyncTarget] == newPVC.Annotations[common.AnnPolicySyncTarget]) {
			return denyChange(common.AnnPolicySyncGuestIntent)
		}
		return admission.Allowed("")
	}
	for _, key := range supervisorPolicySyncAnnotations {
		if policySyncMetadataChanged(oldPVC.Annotations, newPVC.Annotations, key) {
			return denyChange(key)
		}
	}
	if policySyncMetadataChanged(oldPVC.Labels, newPVC.Labels, common.LabelPolicySyncPending) {
		return denyChange(common.LabelPolicySyncPending)
	}
	resultChanged := policySyncMetadataChanged(oldPVC.Annotations, newPVC.Annotations, common.AnnPolicySyncResult)
	pending := oldPVC.Labels[common.LabelPolicySyncPending] == "true"
	target := ptr.Deref(newPVC.Spec.VolumeAttributesClassName, "")
	previous := ptr.Deref(oldPVC.Spec.VolumeAttributesClassName, "")
	vacChanged := pending && target != previous
	if !intentChanged && !resultChanged && !vacChanged {
		return admission.Allowed("")
	}

	key := common.AnnPolicySyncTarget
	if resultChanged {
		key = common.AnnPolicySyncResult
	}
	if intentChanged {
		key = common.AnnPolicySyncGuestIntent
		if _, recorded := oldPVC.Annotations[key]; recorded || resultChanged || vacChanged {
			return denyChange(key)
		}
	}
	hint, hintErr := policysync.ParsePolicySyncHint(oldPVC.Annotations[common.AnnPolicySyncTarget])
	// A new user request for a different VAC is independent of the sweep.
	if vacChanged && !intentChanged && !resultChanged && hintErr == nil && target != hint.TargetVAC {
		return admission.Allowed("")
	}
	if req.Operation != admissionv1.Update || req.SubResource != "" || !pending || oldPVC.UID == "" ||
		oldPVC.DeletionTimestamp != nil || oldPVC.Namespace != req.Namespace || hint == nil || hint.SweepUID == "" ||
		!isPolicySyncGuestWriter(username, req.Namespace) {
		return denyChange(key)
	}
	item, err := syncrequest.ActiveItem(ctx, reader, &oldPVC, hint)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if item == nil || username != "system:serviceaccount:"+req.Namespace+":"+item.Spec.GuestCluster+"-pvcsi" {
		return denyChange(key)
	}
	validHint := hintErr == nil && syncrequest.MatchesHint(hint, &item.Spec)
	if resultChanged {
		result, err := policysync.ParsePolicySyncResult(newPVC.Annotations[key])
		if err != nil || result.SweepUID != hint.SweepUID || vacChanged ||
			(result.State == policysync.PolicySyncResultApplied && !validHint) {
			return denyChange(key)
		}
		if old, err := policysync.ParsePolicySyncResult(oldPVC.Annotations[key]); err == nil &&
			old.SweepUID == hint.SweepUID && old.State == policysync.PolicySyncResultFailed {
			return denyChange(key)
		}
		return admission.Allowed("")
	}
	intent, err := policysync.ParsePolicySyncGuestIntent(newPVC.Annotations[common.AnnPolicySyncGuestIntent])
	if !validHint || err != nil || intent.SweepUID != hint.SweepUID || intent.ItemUID != string(item.UID) ||
		intent.GuestClusterID != item.Spec.GuestClusterID || intent.GuestPVCUID != item.Spec.GuestPVCUID ||
		(item.Status.GuestPVCName != "" && item.Status.GuestPVCName != intent.GuestPVCName) ||
		(item.Status.GuestPVCNamespace != "" && item.Status.GuestPVCNamespace != intent.GuestPVCNamespace) ||
		(previous != hint.PreviousVAC && previous != hint.TargetVAC) {
		return denyChange(key)
	}
	if intentChanged {
		if item.Status.State != policysync.VolumeSyncStateAwaitingGuest {
			return denyChange(key)
		}
		return admission.Allowed("")
	}

	// The resizer can issue the backing change well after the guest patch.
	vac := &storagev1.VolumeAttributesClass{}
	if err := reader.Get(ctx, client.ObjectKey{Name: target}, vac); err != nil && !apierrors.IsNotFound(err) {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if !common.PolicySyncVACMatches(vac, item.Spec.ToStoragePolicyID) {
		return admission.Denied(common.PolicySyncVACMismatch)
	}
	return admission.Allowed("")
}

func policySyncMetadataChanged(oldMetadata, newMetadata map[string]string, key string) bool {
	oldValue, oldExists := oldMetadata[key]
	newValue, newExists := newMetadata[key]
	return oldExists != newExists || oldValue != newValue
}

func isPolicySyncGuestWriter(username, namespace string) bool {
	if namespace == "" {
		return false
	}
	account, matchesNamespace := strings.CutPrefix(username, "system:serviceaccount:"+namespace+":")
	clusterName, hasSuffix := strings.CutSuffix(account, "-pvcsi")
	return matchesNamespace && hasSuffix && clusterName != "" && !strings.Contains(account, ":")
}
