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
	"slices"
	"strings"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// NonMutableFVSAnnotations is the denial message of validatePVCAnnotationsForFVS.
const NonMutableFVSAnnotations = "PVC annotations with the prefix " + common.FVSAnnotationPrefix +
	" can only be set on the PVC in the VKS cluster. User %s cannot add, change or remove: %s"

// validatePVCAnnotationsForFVS allows only the CSI driver to add, change or remove File Volume Service annotations
// (common.FVSAnnotationPrefix) on a Supervisor PVC. The driver of a VKS cluster, for which isPvCSIServiceAccount
// returns true, copies them from the PVC in that cluster, and the Supervisor driver copies them on to the
// FileVolume CR. A change made directly on the Supervisor PVC would be reverted by the next sync.
func validatePVCAnnotationsForFVS(ctx context.Context, request admission.Request,
	isPvCSIServiceAccount func(ctx context.Context, username string) (bool, error)) admission.Response {
	log := logger.GetLogger(ctx)
	username := request.UserInfo.Username
	if request.Operation == admissionv1.Delete || validateCSIServiceAccount(username) {
		return admission.Allowed("")
	}

	newPVC, oldPVC := corev1.PersistentVolumeClaim{}, corev1.PersistentVolumeClaim{}
	if err := json.Unmarshal(request.Object.Raw, &newPVC); err != nil {
		log.Warnf("skipped validation of the File Volume Service annotations of PVC %s/%s: failed to deserialize "+
			"the new object. Error: %v", request.Namespace, request.Name, err)
		return admission.Allowed("")
	}
	if request.Operation == admissionv1.Update {
		if err := json.Unmarshal(request.OldObject.Raw, &oldPVC); err != nil {
			log.Warnf("skipped validation of the File Volume Service annotations of PVC %s/%s: failed to "+
				"deserialize the old object. Error: %v", request.Namespace, request.Name, err)
			return admission.Allowed("")
		}
	}
	changed := changedFVSAnnotations(oldPVC.Annotations, newPVC.Annotations)
	if len(changed) == 0 {
		return admission.Allowed("")
	}

	isPvCSI, err := isPvCSIServiceAccount(ctx, username)
	if err != nil {
		log.Errorf("failed to check whether user %s is the CSI driver of a VKS cluster: %v", username, err)
		return admission.Denied(fmt.Sprintf("failed to validate user information: %v", err))
	}
	if isPvCSI {
		return admission.Allowed("")
	}
	return admission.Denied(fmt.Sprintf(NonMutableFVSAnnotations, username, strings.Join(changed, ", ")))
}

// changedFVSAnnotations returns the sorted keys with common.FVSAnnotationPrefix that differ between two sets of
// annotations.
func changedFVSAnnotations(oldAnnotations, newAnnotations map[string]string) []string {
	var changed []string
	for key, newValue := range newAnnotations {
		if oldValue, ok := oldAnnotations[key]; strings.HasPrefix(key, common.FVSAnnotationPrefix) &&
			(!ok || oldValue != newValue) {
			changed = append(changed, key)
		}
	}
	for key := range oldAnnotations {
		if _, ok := newAnnotations[key]; strings.HasPrefix(key, common.FVSAnnotationPrefix) && !ok {
			changed = append(changed, key)
		}
	}
	slices.Sort(changed)
	return changed
}
