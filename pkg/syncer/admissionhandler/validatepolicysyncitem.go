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
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/json"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	policySyncItemKind = "CnsVolumePolicySyncItem"
	// Leave room for the admission response within the shared webhook's 10s timeout.
	policySyncParentReadTimeout = 3 * time.Second
)

var errPolicySyncAuthorization = errors.New("unable to verify policy sync authorization")

// ValidatePolicySyncItem checks a guest response using an uncached Supervisor reader.
// A namespace can contain multiple VKS clusters. RBAC grants pvCSI patch on the
// whole item, so enforce ownership even when policy sync is disabled.
func ValidatePolicySyncItem(ctx context.Context, apiReader client.Reader,
	req admission.Request) (resp admission.Response) {
	const serviceAccountPrefix = "system:serviceaccount:"
	const suffix = "-pvcsi"
	user := req.UserInfo.Username
	log := logger.GetLogger(ctx).With("item", req.Namespace+"/"+req.Name, "requester", user)
	defer func() {
		if !resp.Allowed && resp.Result != nil {
			log.Debugf("Policy sync item update rejected: %s", resp.Result.Message)
		}
	}()
	if user == "" {
		return admission.Denied("missing requester identity")
	}
	if !strings.HasPrefix(user, serviceAccountPrefix) || !strings.HasSuffix(user, suffix) {
		return admission.Allowed("")
	}
	if req.Operation != admissionv1.Update || req.SubResource != "" {
		return admission.Denied("pvCSI may only update policy sync items")
	}
	// Kind and Resource describe the converted admission object, which can
	// differ from RequestKind and RequestResource for equivalent versions.
	if req.Kind.Group != cnsoperatorapis.GroupName || req.Kind.Version != cnsoperatorapis.Version ||
		req.Kind.Kind != policySyncItemKind || req.Resource.Group != cnsoperatorapis.GroupName ||
		req.Resource.Version != cnsoperatorapis.Version ||
		req.Resource.Resource != cnsoperatorapis.CnsVolumePolicySyncItemPlural {
		return admission.Denied("unsupported policy sync item group, version or resource")
	}

	var old, next policy.CnsVolumePolicySyncItem
	before, err := decodePolicySyncItem(req.OldObject.Raw, &old)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	after, err := decodePolicySyncItem(req.Object.Raw, &next)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	spec := old.Spec
	if old.Namespace == "" || req.Namespace != old.Namespace || spec.GuestCluster == "" ||
		spec.GuestClusterID == "" || spec.GuestPVCUID == "" ||
		user != serviceAccountPrefix+old.Namespace+":"+spec.GuestCluster+suffix {
		log.Warn("pvCSI does not own this policy sync item")
		return admission.Denied("pvCSI does not own this policy sync item")
	}
	if !reflect.DeepEqual(before, after) {
		log.Warn("pvCSI attempted to change fields outside status.guest")
		return admission.Denied("pvCSI may only change status.guest")
	}
	if old.DeletionTimestamp != nil || old.Status.GuestRequestedTime.IsZero() ||
		old.Status.NativePatch != nil || spec.PVCName == "" || spec.TargetVAC == "" || spec.ToStoragePolicyID == "" {
		return admission.Denied("item is not an active guest request")
	}
	// Check the Supervisor tracking and guest watch selectors. Guest transitions
	// use status.state independently of the Supervisor's state label.
	if old.Labels[policy.LabelSyncUID] != spec.SyncUID ||
		old.Labels[policy.LabelGuestCluster] != spec.GuestCluster {
		return admission.Denied("policy sync item labels do not match the request")
	}
	owner := metav1.GetControllerOf(&old)
	if spec.SyncName == "" || spec.SyncUID == "" || spec.PVCUID == "" || req.Name != old.Name ||
		old.Name != policy.ItemName(spec.SyncUID, spec.PVCUID) || owner == nil ||
		owner.APIVersion != cnsoperatorapis.SchemeGroupVersion.String() || owner.Kind != "CnsVolumePolicySync" ||
		owner.Name != spec.SyncName || string(owner.UID) != spec.SyncUID {
		return admission.Denied("item name or controller reference does not match its policy sync")
	}
	if !validGuestTransition(old.Status, next.Status.Guest) {
		return admission.Denied("invalid status.guest transition or guest patch preconditions")
	}

	// A cached parent could still authorize a response after deletion or recreation.
	if apiReader == nil {
		log.Error("policy sync webhook API reader is not configured")
		return admission.Errored(http.StatusInternalServerError, errPolicySyncAuthorization)
	}
	readCtx, cancel := context.WithTimeout(ctx, policySyncParentReadTimeout)
	defer cancel()
	var sweep policy.CnsVolumePolicySync
	if err := apiReader.Get(readCtx, client.ObjectKey{Name: spec.SyncName}, &sweep); err != nil {
		if apierrors.IsNotFound(err) {
			return admission.Denied("policy sync no longer exists")
		}
		log.Errorf("Failed to read parent policy sync %q: %v", spec.SyncName, err)
		return admission.Errored(http.StatusInternalServerError, errPolicySyncAuthorization)
	}
	if sweep.UID != owner.UID || !sweep.AllowsModification() ||
		!slices.Contains(sweep.Finalizers, cnsoperatortypes.CNSVolumePolicySyncFinalizer) {
		return admission.Denied("policy sync is no longer authorizing guest responses")
	}
	return admission.Allowed("")
}

// Compare the original JSON fields so that even fields unknown to this webhook
// during an upgrade stay protected. The API server updates or compacts
// managedFields and increments generation because the item has no /status.
// Clients can also reset managedFields. Exclude this bookkeeping from the
// comparison. Authorization uses field values and the authenticated identity,
// while the two writers use resource-version protection for concurrency.
func decodePolicySyncItem(raw []byte, item *policy.CnsVolumePolicySyncItem) (map[string]any, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, errors.New("expected a policy sync item, got null")
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj, item); err != nil {
		return nil, err
	}
	unstructured.RemoveNestedField(obj, "status", "guest")
	unstructured.RemoveNestedField(obj, "metadata", "managedFields")
	unstructured.RemoveNestedField(obj, "metadata", "generation")
	return obj, nil
}

func validGuestTransition(status policy.CnsVolumePolicySyncItemStatus, next *policy.GuestSyncStatus) bool {
	if status.State != policy.VolumeSyncStateAwaitingGuest && status.State != policy.VolumeSyncStateInProgress {
		return false
	}
	if next == nil || next.LastTransitionTime.IsZero() {
		return false
	}
	switch next.Phase {
	case policy.GuestSyncPhasePrepared, policy.GuestSyncPhaseApplied:
		if next.Reason != "" || next.PVUID == "" || next.PVCResourceVersion == "" ||
			next.TargetVAC == "" || next.TargetVACUID == "" {
			return false
		}
	case policy.GuestSyncPhaseFailed:
		if !slices.Contains(policy.GuestFailureReasons, string(next.Reason)) {
			return false
		}
	default:
		return false
	}

	old := status.Guest
	if old == nil {
		return status.State == policy.VolumeSyncStateAwaitingGuest && next.Phase != policy.GuestSyncPhaseApplied
	}
	if old.PVUID != next.PVUID || old.PVCResourceVersion != next.PVCResourceVersion ||
		old.PreviousVAC != next.PreviousVAC || old.TargetVAC != next.TargetVAC || old.TargetVACUID != next.TargetVACUID {
		return false
	}
	switch old.Phase {
	case policy.GuestSyncPhasePrepared:
		// The Supervisor enters InProgress only after observing Applied.
		return status.State == policy.VolumeSyncStateAwaitingGuest &&
			(next.Phase == policy.GuestSyncPhaseApplied || next.Phase == policy.GuestSyncPhaseFailed)
	case policy.GuestSyncPhaseApplied:
		// After application only a failure of the requested modification is meaningful.
		return next.Phase == policy.GuestSyncPhaseFailed &&
			(next.Reason == policy.ReasonInfeasible || next.Reason == policy.ReasonQuotaExceeded)
	default:
		return false
	}
}
