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

package apigate

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"

	wcpcapabilities "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/wcpcapabilities"
)

// capabilitiesName is the name of the cluster-scoped Capabilities resource that reports the
// activated state of every Supervisor capability.
const capabilitiesName = "supervisor-capabilities"

// capabilitiesGVR is the Capabilities resource. It is read here only to decide whether an
// entry is required, so it is not itself a requirement.
var capabilitiesGVR = wcpcapabilities.SchemeGroupVersion.WithResource("capabilities")

// capabilityReader reads the Capabilities resource at most once per use, so a pass over
// many entries makes a single API call.
type capabilityReader struct {
	dyn    dynamic.Interface
	loaded bool
	object *unstructured.Unstructured
	err    error
}

// activated reports whether the named Supervisor capability is activated. A missing
// Capabilities resource, or a capability that is not listed, counts as not activated.
func (r *capabilityReader) activated(ctx context.Context, name string) (bool, error) {
	if !r.loaded {
		ctx, cancel := context.WithTimeout(ctx, checkTimeout)
		defer cancel()
		r.object, r.err = r.dyn.Resource(capabilitiesGVR).Get(ctx, capabilitiesName, metav1.GetOptions{})
		r.loaded = true
	}
	if r.err != nil {
		if apierrors.IsNotFound(r.err) || meta.IsNoMatchError(r.err) {
			return false, nil
		}
		return false, r.err
	}
	value, found, err := unstructured.NestedBool(r.object.Object, "status", "supervisor", name, "activated")
	if err != nil {
		return false, fmt.Errorf("malformed %s status: %w", wcpcapabilities.GroupName, err)
	}
	return found && value, nil
}
