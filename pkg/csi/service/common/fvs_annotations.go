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
	"encoding/json"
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

// FVSAnnotations returns the annotations that are propagated from a PVC towards the FileVolume CR: the ones
// with FVSAnnotationPrefix, except created-by.
func FVSAnnotations(annotations map[string]string) map[string]string {
	out := make(map[string]string)
	for key, value := range annotations {
		if isPropagatedFVSAnnotation(key) {
			out[key] = value
		}
	}
	return out
}

// syncFVSAnnotations computes the annotations of target after propagating the ones of source to it. Keys of the
// target for which owned returns true are updated or removed to match source. A key that the target has from
// elsewhere is left alone, and returned in conflicts if source wants a different value.
//
// Neither input is modified. changed is false when result equals target.
func syncFVSAnnotations(source, target map[string]string, owned func(key string) bool) (
	result map[string]string, changed bool, conflicts []string) {
	result = make(map[string]string, len(target))
	maps.Copy(result, target)
	desired := FVSAnnotations(source)

	for key := range FVSAnnotations(target) {
		if _, ok := desired[key]; !ok && owned(key) {
			delete(result, key)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(desired)) {
		if existing, exists := target[key]; exists && !owned(key) {
			if existing != desired[key] {
				conflicts = append(conflicts, key)
			}
			continue
		}
		result[key] = desired[key]
	}
	return result, !maps.Equal(result, target), conflicts
}

// annotationsSetBy returns the annotation keys of obj that the field manager set last, from the ownership that
// the API server tracks in metadata.managedFields. A key that another manager has since changed is not included.
func annotationsSetBy(obj metav1.Object, manager string) (map[string]struct{}, error) {
	keys := make(map[string]struct{})
	for _, entry := range obj.GetManagedFields() {
		if entry.Manager != manager || entry.FieldsV1 == nil {
			continue
		}
		var fields struct {
			Metadata struct {
				Annotations map[string]json.RawMessage `json:"f:annotations"`
			} `json:"f:metadata"`
		}
		if err := json.Unmarshal(entry.FieldsV1.GetRawBytes(), &fields); err != nil {
			return nil, fmt.Errorf("parse managedFields of manager %q: %w", manager, err)
		}
		for field := range fields.Metadata.Annotations {
			if key, ok := strings.CutPrefix(field, "f:"); ok {
				keys[key] = struct{}{}
			}
		}
	}
	return keys, nil
}

// PVCGetter returns the PVC whose File Volume Service annotations are propagated.
type PVCGetter func(ctx context.Context) (*v1.PersistentVolumeClaim, error)

// PropagateFVSAnnotationsToPVC makes the File Volume Service annotations of a Supervisor PVC match the ones of
// its guest PVC. All of them come from the guest cluster, because the Supervisor webhook does not let users set
// them on a Supervisor PVC.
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
		},
		func(ctrlclient.Object) (func(string) bool, error) {
			return func(string) bool { return true }, nil
		})
}

// PropagateFVSAnnotationsToFileVolume propagates the File Volume Service annotations of a Supervisor PVC to
// its FileVolume CR. The File Volume Service can set annotations with the same prefix on the FileVolume. Only the
// ones that the driver set, as tracked by the API server for FileVolumeFieldOwner, are updated or removed.
func PropagateFVSAnnotationsToFileVolume(ctx context.Context, client ctrlclient.Client, namespace, name string,
	source PVCGetter) error {
	return propagateFVSAnnotations(ctx, source, fmt.Sprintf("FileVolume %s/%s", namespace, name),
		func() (ctrlclient.Object, error) {
			fv := &fvv1alpha1.FileVolume{}
			return fv, client.Get(ctx, ctrlclient.ObjectKey{Namespace: namespace, Name: name}, fv)
		},
		func(target ctrlclient.Object, patch ctrlclient.Patch) error {
			return client.Patch(ctx, target, patch, ctrlclient.FieldOwner(FileVolumeFieldOwner))
		},
		func(target ctrlclient.Object) (func(string) bool, error) {
			keys, err := annotationsSetBy(target, FileVolumeFieldOwner)
			return func(key string) bool {
				_, ok := keys[key]
				return ok
			}, err
		})
}

// propagateFVSAnnotations applies syncFVSAnnotations to the object returned by get, with the keys that ownership
// reports as owned. The patch is conditional on the resourceVersion that was read, and is computed again on a
// conflict, so that it cannot revert a concurrent propagation or a change by the File Volume Service.
func propagateFVSAnnotations(ctx context.Context, source PVCGetter, targetName string,
	get func() (ctrlclient.Object, error), apply func(ctrlclient.Object, ctrlclient.Patch) error,
	ownership func(ctrlclient.Object) (func(key string) bool, error)) error {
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
		owned, err := ownership(target)
		if err != nil {
			return err
		}
		annotations, changed, conflicts := syncFVSAnnotations(pvc.Annotations, target.GetAnnotations(), owned)
		if len(conflicts) > 0 {
			log.Warnf("not propagating annotations %v of PVC %s/%s: %s already has them with different values "+
				"that were not set by the CSI driver", conflicts, pvc.Namespace, pvc.Name, targetName)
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
