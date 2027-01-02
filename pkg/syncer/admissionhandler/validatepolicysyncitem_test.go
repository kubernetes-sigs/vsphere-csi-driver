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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	vmoperator "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	byokv1 "github.com/vmware-tanzu/vm-operator/external/byok/api/v1alpha1"
	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	policyOwner      = "system:serviceaccount:team-a:prod-pvcsi"
	policyController = "system:serviceaccount:vmware-system-csi:vsphere-csi-controller"
)

func policySweep() *policy.CnsVolumePolicySync {
	return &policy.CnsVolumePolicySync{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sweep", UID: "sweep-uid", Finalizers: []string{cnsoperatortypes.CNSVolumePolicySyncFinalizer},
		},
		Spec: policy.CnsVolumePolicySyncSpec{AllVolumes: true},
		Status: policy.CnsVolumePolicySyncStatus{
			Phase: policy.SyncPhaseModifying,
			Conditions: []metav1.Condition{{
				Type: policy.ConditionScanComplete, Status: metav1.ConditionTrue,
				Reason: policy.ReasonScanned, LastTransitionTime: metav1.Now(),
			}},
		},
	}
}

func policyItem(sweep *policy.CnsVolumePolicySync) *policy.CnsVolumePolicySyncItem {
	now := metav1.Now()
	owner := metav1.NewControllerRef(sweep, apis.SchemeGroupVersion.WithKind("CnsVolumePolicySync"))
	return &policy.CnsVolumePolicySyncItem{
		ObjectMeta: metav1.ObjectMeta{
			Name: policy.ItemName(string(sweep.UID), "claim-uid"), Namespace: "team-a",
			OwnerReferences: []metav1.OwnerReference{*owner},
			Labels: map[string]string{
				policy.LabelSync: sweep.Name, policy.LabelSyncUID: string(sweep.UID),
				policy.LabelGuestCluster: "prod", policy.LabelState: "AwaitingGuest",
			},
		},
		Spec: policy.CnsVolumePolicySyncItemSpec{
			SyncName: sweep.Name, SyncUID: string(sweep.UID), PVCName: "claim", PVCUID: "claim-uid",
			GuestCluster: "prod", GuestClusterID: "prod-id", GuestPVCUID: "guest-uid",
			TargetVAC: "sv-gold", ToStoragePolicyID: "gold-id",
		},
		Status: policy.CnsVolumePolicySyncItemStatus{
			State: policy.VolumeSyncStateAwaitingGuest, LastTransitionTime: now, GuestRequestedTime: &now,
		},
	}
}

func policyGuest(phase policy.GuestSyncPhase) *policy.GuestSyncStatus {
	if phase == "" {
		return nil
	}
	guest := &policy.GuestSyncStatus{
		Phase: phase, PVUID: "pv", PVCResourceVersion: "opaque", TargetVAC: "gold", TargetVACUID: "vac",
		LastTransitionTime: metav1.Now(),
	}
	if phase == policy.GuestSyncPhaseFailed {
		guest.Reason = policy.ReasonInfeasible
	}
	return guest
}

func policyRequest(t *testing.T, old, next *policy.CnsVolumePolicySyncItem, user string) admission.Request {
	return admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Kind: metav1.GroupVersionKind{Group: apis.GroupName, Version: apis.Version, Kind: policySyncItemKind},
		Resource: metav1.GroupVersionResource{
			Group: apis.GroupName, Version: apis.Version, Resource: apis.CnsVolumePolicySyncItemPlural,
		},
		Operation: admissionv1.Update, Name: old.Name, Namespace: old.Namespace,
		UserInfo:  authenticationv1.UserInfo{Username: user},
		OldObject: runtime.RawExtension{Raw: jsonOf(t, old)}, Object: runtime.RawExtension{Raw: jsonOf(t, next)},
	}}
}

func policyWebhook(t *testing.T, sweep *policy.CnsVolumePolicySync) *CSISupervisorWebhook {
	scheme, err := supervisorWebhookScheme(false)
	require.NoError(t, err)
	reader := fake.NewClientBuilder().WithScheme(scheme)
	if sweep != nil {
		reader.WithObjects(sweep)
	}
	return &CSISupervisorWebhook{apiReader: reader.Build()}
}

func TestPolicySyncWebhookScheme(t *testing.T) {
	for _, byok := range []bool{false, true} {
		scheme, err := supervisorWebhookScheme(byok)
		require.NoError(t, err)
		require.Equal(t, byok, scheme.Recognizes(byokv1.GroupVersion.WithKind("EncryptionClass")))
		require.Equal(t, byok, scheme.Recognizes(vmoperator.GroupVersion.WithKind("VirtualMachine")))
		for _, obj := range []runtime.Object{&corev1.PersistentVolumeClaim{}, policySweep(), policyItem(policySweep())} {
			_, _, err = scheme.ObjectKinds(obj)
			require.NoError(t, err)
		}
	}
}

func TestPolicySyncGuestTransitions(t *testing.T) {
	sweep := policySweep()
	h := policyWebhook(t, sweep)
	const (
		prepared = policy.GuestSyncPhasePrepared
		applied  = policy.GuestSyncPhaseApplied
		failed   = policy.GuestSyncPhaseFailed
	)
	phases := []policy.GuestSyncPhase{"", prepared, applied, failed}
	for _, state := range []policy.VolumeSyncState{policy.VolumeSyncStateAwaitingGuest, policy.VolumeSyncStateInProgress} {
		for _, from := range phases {
			for _, to := range phases {
				t.Run(fmt.Sprintf("%s/%s-to-%s", state, from, to), func(t *testing.T) {
					old := policyItem(sweep)
					old.Status.State, old.Status.Guest = state, policyGuest(from)
					old.Labels[policy.LabelState] = string(state)
					next := old.DeepCopy()
					next.Status.Guest = policyGuest(to)
					want := from == applied && to == failed
					if state == policy.VolumeSyncStateAwaitingGuest {
						want = want || (from == "" && (to == prepared || to == failed)) ||
							(from == prepared && (to == applied || to == failed))
					}
					for user, allowed := range map[string]bool{
						policyOwner: want, policyController: true,
						"system:serviceaccount:team-a:other":       true,
						"system:serviceaccount:team-a:other-pvcsi": false,
						"system:serviceaccount:team-b:prod-pvcsi":  false,
					} {
						resp := h.Handle(t.Context(), policyRequest(t, old, next, user))
						require.Equal(t, allowed, resp.Allowed, "%s: %v", user, resp.Result)
					}
				})
			}
		}
	}
}

func TestPolicySyncGuestTransitionsIgnoreStateLabel(t *testing.T) {
	sweep := policySweep()
	h := policyWebhook(t, sweep)
	old := policyItem(sweep)
	delete(old.Labels, policy.LabelState)
	prepared := old.DeepCopy()
	prepared.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	require.True(t, h.Handle(t.Context(), policyRequest(t, old, prepared, policyOwner)).Allowed)

	prepared.Labels[policy.LabelState] = string(policy.VolumeSyncStatePlanned)
	applied := prepared.DeepCopy()
	applied.Status.Guest.Phase = policy.GuestSyncPhaseApplied
	require.True(t, h.Handle(t.Context(), policyRequest(t, prepared, applied, policyOwner)).Allowed)

	// Only the Supervisor may repair a stale label.
	applied.Labels[policy.LabelState] = string(applied.Status.State)
	require.False(t, h.Handle(t.Context(), policyRequest(t, prepared, applied, policyOwner)).Allowed)
}

func TestPolicySyncGuestPreconditions(t *testing.T) {
	sweep := policySweep()
	h := policyWebhook(t, sweep)
	old := policyItem(sweep)
	next := old.DeepCopy()
	for _, reason := range append([]string{"", policy.ReasonGuestNotResponding, policy.ReasonPatchFailed},
		policy.GuestFailureReasons...) {
		next.Status.Guest = &policy.GuestSyncStatus{
			Phase: policy.GuestSyncPhaseFailed, Reason: policy.GuestFailureReason(reason), LastTransitionTime: metav1.Now(),
		}
		resp := h.Handle(t.Context(), policyRequest(t, old, next, policyOwner))
		want := reason != "" && reason != policy.ReasonGuestNotResponding && reason != policy.ReasonPatchFailed
		require.Equal(t, want, resp.Allowed, "preflight reason %q", reason)
	}
	for name, change := range map[string]func(*policy.GuestSyncStatus){
		"PV UID":      func(g *policy.GuestSyncStatus) { g.PVUID = "" },
		"PVC version": func(g *policy.GuestSyncStatus) { g.PVCResourceVersion = "" },
		"target":      func(g *policy.GuestSyncStatus) { g.TargetVAC = "" },
		"target UID":  func(g *policy.GuestSyncStatus) { g.TargetVACUID = "" },
		"timestamp":   func(g *policy.GuestSyncStatus) { g.LastTransitionTime = metav1.Time{} },
		"reason":      func(g *policy.GuestSyncStatus) { g.Reason = policy.ReasonAttached },
		"phase":       func(g *policy.GuestSyncStatus) { g.Phase = "Unknown" },
	} {
		next.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
		change(next.Status.Guest)
		require.False(t, h.Handle(t.Context(), policyRequest(t, old, next, policyOwner)).Allowed, name)
	}

	for _, transition := range [][2]policy.GuestSyncPhase{
		{policy.GuestSyncPhasePrepared, policy.GuestSyncPhaseApplied},
		{policy.GuestSyncPhasePrepared, policy.GuestSyncPhaseFailed},
		{policy.GuestSyncPhaseApplied, policy.GuestSyncPhaseFailed},
	} {
		for _, previousVAC := range []string{"", "silver"} {
			old.Status.Guest = policyGuest(transition[0])
			old.Status.Guest.PreviousVAC = previousVAC
			next.Status.Guest = policyGuest(transition[1])
			next.Status.Guest.PreviousVAC = previousVAC
			require.True(t, h.Handle(t.Context(), policyRequest(t, old, next, policyOwner)).Allowed)
			for name, change := range map[string]func(*policy.GuestSyncStatus){
				"PV UID":         func(g *policy.GuestSyncStatus) { g.PVUID = "other" },
				"PVC version":    func(g *policy.GuestSyncStatus) { g.PVCResourceVersion = "new" },
				"previous":       func(g *policy.GuestSyncStatus) { g.PreviousVAC = "bronze" },
				"clear previous": func(g *policy.GuestSyncStatus) { g.PreviousVAC = "" },
				"target":         func(g *policy.GuestSyncStatus) { g.TargetVAC = "other" },
				"target UID":     func(g *policy.GuestSyncStatus) { g.TargetVACUID = "other" },
			} {
				changed := next.DeepCopy()
				change(changed.Status.Guest)
				if name == "clear previous" && previousVAC == "" {
					continue
				}
				require.False(t, h.Handle(t.Context(), policyRequest(t, old, changed, policyOwner)).Allowed,
					"%s -> %s, previous VAC %q, %s", transition[0], transition[1], previousVAC, name)
			}
		}
	}
}

func TestPolicySyncRejectsMixedUpdates(t *testing.T) {
	sweep := policySweep()
	h := policyWebhook(t, sweep)
	old := policyItem(sweep)
	for name, change := range map[string]func(*policy.CnsVolumePolicySyncItem){
		"label":      func(i *policy.CnsVolumePolicySyncItem) { i.Labels[policy.LabelState] = "Succeeded" },
		"annotation": func(i *policy.CnsVolumePolicySyncItem) { i.Annotations = map[string]string{"key": "value"} },
		"owner":      func(i *policy.CnsVolumePolicySyncItem) { i.OwnerReferences = nil },
		"finalizer":  func(i *policy.CnsVolumePolicySyncItem) { i.Finalizers = []string{"test"} },
		"version":    func(i *policy.CnsVolumePolicySyncItem) { i.ResourceVersion = "other" },
		"spec":       func(i *policy.CnsVolumePolicySyncItem) { i.Spec.GuestCluster = "other" },
		"state":      func(i *policy.CnsVolumePolicySyncItem) { i.Status.State = policy.VolumeSyncStateInProgress },
		"time":       func(i *policy.CnsVolumePolicySyncItem) { i.Status.GuestRequestedTime = nil },
		"display":    func(i *policy.CnsVolumePolicySyncItem) { i.Status.GuestPVCName = "other" },
		"native":     func(i *policy.CnsVolumePolicySyncItem) { i.Status.NativePatch = &policy.NativePatchStatus{} },
	} {
		next := old.DeepCopy()
		next.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
		change(next)
		require.False(t, h.Handle(t.Context(), policyRequest(t, old, next, policyOwner)).Allowed, name)
	}

	// A newer Supervisor may have added fields the webhook cannot decode yet.
	next := old.DeepCopy()
	next.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	req := policyRequest(t, old, next, policyOwner)
	var before, after map[string]any
	require.NoError(t, json.Unmarshal(req.OldObject.Raw, &before))
	require.NoError(t, json.Unmarshal(req.Object.Raw, &after))
	beforeStatus, afterStatus := before["status"].(map[string]any), after["status"].(map[string]any)
	afterStatus["futureField"] = "guest edit"
	req.Object.Raw = jsonOf(t, after)
	require.False(t, h.Handle(t.Context(), req).Allowed)
	beforeStatus["futureField"] = "supervisor value"
	afterStatus["futureField"] = "supervisor value"
	req.OldObject.Raw, req.Object.Raw = jsonOf(t, before), jsonOf(t, after)
	require.True(t, h.Handle(t.Context(), req).Allowed)
	afterStatus["futureField"] = "guest edit"
	req.Object.Raw = jsonOf(t, after)
	require.False(t, h.Handle(t.Context(), req).Allowed)
	delete(afterStatus, "futureField")
	req.Object.Raw = jsonOf(t, after)
	require.False(t, h.Handle(t.Context(), req).Allowed)
}

func TestPolicySyncRejectsInvalidAuthority(t *testing.T) {
	sweep := policySweep()
	h := policyWebhook(t, sweep)
	now := metav1.Now()
	request := func(old *policy.CnsVolumePolicySyncItem) admission.Request {
		next := old.DeepCopy()
		next.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
		return policyRequest(t, old, next, policyOwner)
	}
	for name, change := range map[string]func(*policy.CnsVolumePolicySyncItem){
		"native":              func(i *policy.CnsVolumePolicySyncItem) { i.Spec.GuestCluster = "" },
		"cluster ID":          func(i *policy.CnsVolumePolicySyncItem) { i.Spec.GuestClusterID = "" },
		"claim UID":           func(i *policy.CnsVolumePolicySyncItem) { i.Spec.GuestPVCUID = "" },
		"PVC name":            func(i *policy.CnsVolumePolicySyncItem) { i.Spec.PVCName = "" },
		"PVC UID":             func(i *policy.CnsVolumePolicySyncItem) { i.Spec.PVCUID = "" },
		"sync name":           func(i *policy.CnsVolumePolicySyncItem) { i.Spec.SyncName = "" },
		"sync UID":            func(i *policy.CnsVolumePolicySyncItem) { i.Spec.SyncUID = "" },
		"target":              func(i *policy.CnsVolumePolicySyncItem) { i.Spec.TargetVAC = "" },
		"policy ID":           func(i *policy.CnsVolumePolicySyncItem) { i.Spec.ToStoragePolicyID = "" },
		"native intent":       func(i *policy.CnsVolumePolicySyncItem) { i.Status.NativePatch = &policy.NativePatchStatus{} },
		"item name":           func(i *policy.CnsVolumePolicySyncItem) { i.Name = "other" },
		"deleting":            func(i *policy.CnsVolumePolicySyncItem) { i.DeletionTimestamp = &now },
		"no UID label":        func(i *policy.CnsVolumePolicySyncItem) { delete(i.Labels, policy.LabelSyncUID) },
		"wrong UID label":     func(i *policy.CnsVolumePolicySyncItem) { i.Labels[policy.LabelSyncUID] = "other" },
		"no routing label":    func(i *policy.CnsVolumePolicySyncItem) { delete(i.Labels, policy.LabelGuestCluster) },
		"wrong routing label": func(i *policy.CnsVolumePolicySyncItem) { i.Labels[policy.LabelGuestCluster] = "other" },
		"missing owner":       func(i *policy.CnsVolumePolicySyncItem) { i.OwnerReferences = nil },
		"not controller":      func(i *policy.CnsVolumePolicySyncItem) { i.OwnerReferences[0].Controller = new(false) },
		"owner UID":           func(i *policy.CnsVolumePolicySyncItem) { i.OwnerReferences[0].UID = "other" },
		"owner kind":          func(i *policy.CnsVolumePolicySyncItem) { i.OwnerReferences[0].Kind = "Other" },
		"owner version":       func(i *policy.CnsVolumePolicySyncItem) { i.OwnerReferences[0].APIVersion = "v1" },
		"owner name":          func(i *policy.CnsVolumePolicySyncItem) { i.OwnerReferences[0].Name = "other" },
		"planned":             func(i *policy.CnsVolumePolicySyncItem) { i.Status.State = policy.VolumeSyncStatePlanned },
		"terminal":            func(i *policy.CnsVolumePolicySyncItem) { i.Status.State = policy.VolumeSyncStateSucceeded },
		"missing request":     func(i *policy.CnsVolumePolicySyncItem) { i.Status.GuestRequestedTime = nil },
	} {
		old := policyItem(sweep)
		change(old)
		require.False(t, h.Handle(t.Context(), request(old)).Allowed, name)
	}
	req := request(policyItem(sweep))
	for name, change := range map[string]func(*policy.CnsVolumePolicySync){
		"missing cleanup finalizer": func(s *policy.CnsVolumePolicySync) { s.Finalizers = []string{"cns.vmware.com/other"} },
		"recreated":                 func(s *policy.CnsVolumePolicySync) { s.UID = "other" },
		"deleting":                  func(s *policy.CnsVolumePolicySync) { s.DeletionTimestamp = &now },
		"dry run":                   func(s *policy.CnsVolumePolicySync) { s.Spec.DryRun = true },
		"terminal":                  func(s *policy.CnsVolumePolicySync) { s.Status.Phase = policy.SyncPhaseCompleted },
		"incomplete":                func(s *policy.CnsVolumePolicySync) { s.Status.Conditions = nil },
		"scanning":                  func(s *policy.CnsVolumePolicySync) { s.Status.Phase = policy.SyncPhaseScanning },
		"retiring after inventory mismatch": func(s *policy.CnsVolumePolicySync) {
			s.Status.Conditions = append(s.Status.Conditions, metav1.Condition{
				Type: policy.ConditionReady, Status: metav1.ConditionFalse, Reason: policy.ReasonItemsMissing,
			})
		},
		"scan false": func(s *policy.CnsVolumePolicySync) {
			s.Status.Conditions[0].Status = metav1.ConditionFalse
		},
		"scan unknown": func(s *policy.CnsVolumePolicySync) {
			s.Status.Conditions[0].Status = metav1.ConditionUnknown
		},
	} {
		parent := sweep.DeepCopy()
		change(parent)
		require.False(t, policyWebhook(t, parent).Handle(t.Context(), req).Allowed, name)
	}
	require.False(t, policyWebhook(t, nil).Handle(t.Context(), req).Allowed)
	for name, change := range map[string]func(*admission.Request){
		"missing user":      func(r *admission.Request) { r.UserInfo.Username = "" },
		"missing namespace": func(r *admission.Request) { r.Namespace = "" },
		"request name":      func(r *admission.Request) { r.Name = "other" },
		"missing old":       func(r *admission.Request) { r.OldObject.Raw = nil },
		"malformed new":     func(r *admission.Request) { r.Object.Raw = []byte("{") },
		"malformed account": func(r *admission.Request) { r.UserInfo.Username = "system:serviceaccount:prod-pvcsi" },
	} {
		bad := req
		change(&bad)
		require.False(t, h.Handle(t.Context(), bad).Allowed, name)
	}
}

func TestPolicySyncRequestEnvelope(t *testing.T) {
	sweep := policySweep()
	h := policyWebhook(t, sweep)
	old := policyItem(sweep)
	next := old.DeepCopy()
	next.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	req := policyRequest(t, old, next, policyOwner)
	for name, change := range map[string]func(*admission.Request){
		"group":            func(r *admission.Request) { r.Kind.Group = "other.example.com" },
		"version":          func(r *admission.Request) { r.Kind.Version = "v1beta1" },
		"kind":             func(r *admission.Request) { r.Kind.Kind = "Other" },
		"resource group":   func(r *admission.Request) { r.Resource.Group = "other.example.com" },
		"resource version": func(r *admission.Request) { r.Resource.Version = "v1beta1" },
		"resource name":    func(r *admission.Request) { r.Resource.Resource = "other" },
		"create":           func(r *admission.Request) { r.Operation = admissionv1.Create },
		"delete":           func(r *admission.Request) { r.Operation = admissionv1.Delete },
		"subresource":      func(r *admission.Request) { r.SubResource = "status" },
	} {
		t.Run(name, func(t *testing.T) {
			bad := req
			change(&bad)
			require.False(t, h.Handle(t.Context(), bad).Allowed)
		})
	}
	// Equivalent matching can deliver v1alpha1 even when the original request
	// used a different served version. Validate the converted object.
	originalKind, originalResource := req.Kind, req.Resource
	originalKind.Version, originalResource.Version = "v1beta1", "v1beta1"
	req.RequestKind, req.RequestResource = &originalKind, &originalResource
	require.True(t, h.Handle(t.Context(), req).Allowed)

	// An unrelated API group using the same kind is outside this rule.
	req.Kind.Group, req.Resource.Group = "other.example.com", "other.example.com"
	req.OldObject.Raw = nil
	require.True(t, h.Handle(t.Context(), req).Allowed)
}

func TestPolicySyncDecodeError(t *testing.T) {
	sweep := policySweep()
	h := policyWebhook(t, sweep)
	old := policyItem(sweep)
	next := old.DeepCopy()
	next.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	for _, oldObject := range []bool{true, false} {
		req := policyRequest(t, old, next, policyOwner)
		target := &req.Object
		if oldObject {
			target = &req.OldObject
		}
		var raw map[string]any
		require.NoError(t, json.Unmarshal(target.Raw, &raw))
		raw["spec"].(map[string]any)["pvcName"] = 123
		target.Raw = jsonOf(t, raw)
		resp := h.Handle(t.Context(), req)
		require.False(t, resp.Allowed)
		require.EqualValues(t, http.StatusBadRequest, resp.Result.Code)
		target.Raw = []byte("null")
		resp = h.Handle(t.Context(), req)
		require.False(t, resp.Allowed)
		require.EqualValues(t, http.StatusBadRequest, resp.Result.Code)
	}
}

func TestPolicySyncParentReadFailures(t *testing.T) {
	sweep := policySweep()
	h := policyWebhook(t, sweep)
	old := policyItem(sweep)
	next := old.DeepCopy()
	next.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	req := policyRequest(t, old, next, policyOwner)
	// Even if a cached client can authorize the request, an unavailable live
	// reader must deny it.
	h.Client = h.apiReader.(client.Client)
	for name, readErr := range map[string]error{
		"forbidden":  apierrors.NewForbidden(apis.Resource(apis.CnsVolumePolicySyncPlural), sweep.Name, fmt.Errorf("denied")),
		"timeout":    apierrors.NewTimeoutError("parent read timed out", 0),
		"nil reader": nil,
	} {
		t.Run(name, func(t *testing.T) {
			h.apiReader = nil
			if readErr != nil {
				h.apiReader = fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
					Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
						return readErr
					},
				}).Build()
			}
			resp := h.Handle(t.Context(), req)
			require.False(t, resp.Allowed)
			require.EqualValues(t, http.StatusInternalServerError, resp.Result.Code)
			require.Equal(t, "unable to verify policy sync authorization", resp.Result.Message)
		})
	}
}

func TestPolicySyncConcurrentParentReads(t *testing.T) {
	sweep := policySweep()
	old := policyItem(sweep)
	next := old.DeepCopy()
	next.Status.Guest = policyGuest(policy.GuestSyncPhasePrepared)
	req := policyRequest(t, old, next, policyOwner)
	h := policyWebhook(t, sweep)
	// Every request, including dry runs, needs its own bounded live read.
	var reads atomic.Int32
	live := h.apiReader
	h.apiReader = fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, _ client.WithWatch, key client.ObjectKey,
			obj client.Object, opts ...client.GetOption) error {
			reads.Add(1)
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > policySyncParentReadTimeout {
				return fmt.Errorf("missing or excessive parent read timeout")
			}
			return live.Get(ctx, key, obj, opts...)
		},
	}).Build()
	for _, dryRun := range []bool{true, false} {
		t.Run(fmt.Sprintf("dryRun=%t", dryRun), func(t *testing.T) {
			t.Parallel()
			r := req
			r.DryRun = &dryRun
			require.True(t, h.Handle(t.Context(), r).Allowed)
		})
	}
	t.Cleanup(func() { require.EqualValues(t, 2, reads.Load()) })
}

func TestPolicySyncAfterAppliedReasons(t *testing.T) {
	for _, state := range []policy.VolumeSyncState{policy.VolumeSyncStateAwaitingGuest, policy.VolumeSyncStateInProgress} {
		status := policy.CnsVolumePolicySyncItemStatus{State: state, Guest: policyGuest(policy.GuestSyncPhaseApplied)}
		for _, reason := range policy.GuestFailureReasons {
			next := policyGuest(policy.GuestSyncPhaseFailed)
			next.Reason = policy.GuestFailureReason(reason)
			want := reason == policy.ReasonInfeasible || reason == policy.ReasonQuotaExceeded
			require.Equal(t, want, validGuestTransition(status, next), "%s/%s", state, reason)
		}
	}
}
