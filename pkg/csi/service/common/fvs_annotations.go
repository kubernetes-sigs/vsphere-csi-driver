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

package common

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	fvv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/filevolume/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// isPropagatedFVSAnnotation reports whether key is copied from a PVC towards the FileVolume CR. The
// created-by annotation is not: only the CSI driver sets it, when it creates the FileVolume.
func isPropagatedFVSAnnotation(key string) bool {
	return strings.HasPrefix(key, FVSAnnotationPrefix) && key != fvv1alpha1.AnnotationCreatedBy
}

// FVSAnnotationsEqual reports whether two objects carry the same propagated File Volume Service annotations.
func FVSAnnotationsEqual(a, b map[string]string) bool {
	return maps.Equal(propagatedFVSAnnotations(a), propagatedFVSAnnotations(b))
}

func propagatedFVSAnnotations(annotations map[string]string) map[string]string {
	out := make(map[string]string)
	for key, value := range annotations {
		if isPropagatedFVSAnnotation(key) {
			out[key] = value
		}
	}
	return out
}

// SyncFVSAnnotations computes the annotations of target after copying the File Volume Service annotations
// (FVSAnnotationPrefix) of source to it. It is used for both hops: guest PVC to Supervisor PVC, and
// Supervisor PVC to FileVolume CR.
//
// The target can have annotations with this prefix that did not come from source, for example ones set by the
// File Volume Service on the FileVolume. The keys copied from source are therefore recorded on the target in
// AnnKeyPropagatedFVSAnnotations, and only those are updated or removed. A key that source wants to set to a
// different value than the one the target already has from elsewhere is left alone and returned in conflicts.
//
// Neither input is modified. changed is false when result equals target.
func SyncFVSAnnotations(source, target map[string]string) (result map[string]string, changed bool,
	conflicts []string) {
	result = make(map[string]string, len(target))
	maps.Copy(result, target)
	desired := propagatedFVSAnnotations(source)

	owned := make(map[string]struct{})
	for _, key := range strings.Split(target[AnnKeyPropagatedFVSAnnotations], ",") {
		// The record can be edited by users of the target, so it must not extend what is managed here.
		if !isPropagatedFVSAnnotation(key) {
			continue
		}
		owned[key] = struct{}{}
		if _, ok := desired[key]; !ok {
			delete(result, key)
		}
	}

	var propagated []string
	for _, key := range slices.Sorted(maps.Keys(desired)) {
		if _, ok := owned[key]; !ok {
			if existing, exists := target[key]; exists {
				if existing != desired[key] {
					conflicts = append(conflicts, key)
				}
				continue
			}
		}
		result[key] = desired[key]
		propagated = append(propagated, key)
	}

	if len(propagated) > 0 {
		result[AnnKeyPropagatedFVSAnnotations] = strings.Join(propagated, ",")
	} else {
		delete(result, AnnKeyPropagatedFVSAnnotations)
	}
	return result, !maps.Equal(result, target), conflicts
}

// PVCGetter returns the PVC whose File Volume Service annotations are propagated.
type PVCGetter func(ctx context.Context) (*v1.PersistentVolumeClaim, error)

// PropagateFVSAnnotationsToPVC propagates the File Volume Service annotations of a guest PVC to its
// Supervisor PVC.
func PropagateFVSAnnotationsToPVC(ctx context.Context, client kubernetes.Interface, namespace, name string,
	source PVCGetter) error {
	pvcs := client.CoreV1().PersistentVolumeClaims(namespace)
	return propagateFVSAnnotations(ctx, source, fmt.Sprintf("Supervisor PVC %s/%s", namespace, name),
		func() (ctrlclient.Object, error) {
			return pvcs.Get(ctx, name, metav1.GetOptions{})
		},
		func(target ctrlclient.Object, patch ctrlclient.Patch) error {
			data, err := patch.Data(target)
			if err != nil {
				return err
			}
			_, err = pvcs.Patch(ctx, name, patch.Type(), data, metav1.PatchOptions{})
			return err
		})
}

// PropagateFVSAnnotationsToFileVolume propagates the File Volume Service annotations of a Supervisor PVC to
// its FileVolume CR.
func PropagateFVSAnnotationsToFileVolume(ctx context.Context, client ctrlclient.Client, namespace, name string,
	source PVCGetter) error {
	return propagateFVSAnnotations(ctx, source, fmt.Sprintf("FileVolume %s/%s", namespace, name),
		func() (ctrlclient.Object, error) {
			fv := &fvv1alpha1.FileVolume{}
			return fv, client.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: name}, fv)
		},
		func(target ctrlclient.Object, patch ctrlclient.Patch) error {
			return client.Patch(ctx, target, patch)
		})
}

// propagateFVSAnnotations applies SyncFVSAnnotations to the object returned by get. The patch is conditional on
// the resourceVersion that was read, and is computed again on a conflict: a concurrent propagation could
// otherwise overwrite the record of propagated keys, and a key missing from it is never updated or removed.
func propagateFVSAnnotations(ctx context.Context, source PVCGetter, targetName string,
	get func() (ctrlclient.Object, error), apply func(ctrlclient.Object, ctrlclient.Patch) error) error {
	log := logger.GetLogger(ctx)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		target, err := get()
		if err != nil {
			return err
		}
		// Read the PVC after the target, so that a newer change already on the target is not reverted.
		pvc, err := source(ctx)
		if err != nil {
			return err
		}
		annotations, changed, conflicts := SyncFVSAnnotations(pvc.Annotations, target.GetAnnotations())
		if len(conflicts) > 0 {
			log.Warnf("not propagating annotations %v of PVC %s/%s: %s already has them with different values "+
				"that were not propagated from the PVC", conflicts, pvc.Namespace, pvc.Name, targetName)
		}
		if !changed {
			return nil
		}
		patch := ctrlclient.MergeFromWithOptions(target.DeepCopyObject().(ctrlclient.Object),
			ctrlclient.MergeFromWithOptimisticLock{})
		target.SetAnnotations(annotations)
		if err := apply(target, patch); err != nil {
			return err
		}
		log.Infof("propagated the File Volume Service annotations of PVC %s/%s to %s",
			pvc.Namespace, pvc.Name, targetName)
		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to propagate the File Volume Service annotations to %s: %w", targetName, err)
	}
	return nil
}
