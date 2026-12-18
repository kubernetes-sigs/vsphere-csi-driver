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
// Package v1alpha1 contains the CnsVolumePolicySync and CnsVolumePolicySyncItem APIs.
//
// zz_generated.deepcopy.go and the CRD YAMLs embedded from pkg/apis/cnsoperator/config are
// generated with controller-gen v0.19.0 (the version the Makefile pins). No Makefile target
// covers them; regenerate from the repository root after changing the types:
//
// For the generated Go file, pass a header file containing the Apache license above and
// run goimports v0.1.1 on the result, as required by make fmt.
//
//	controller-gen object:headerFile=/path/to/header.txt paths=./pkg/apis/cnsoperator/cnsvolumepolicysync/...
//	goimports -w pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1/zz_generated.deepcopy.go
//	controller-gen crd paths=./pkg/apis/cnsoperator/cnsvolumepolicysync/... \
//	    output:crd:dir=pkg/apis/cnsoperator/config
//
// The tests in that directory (cnsvolumepolicysync_crd_test.go) check the embedded YAML.
// TestCnsVolumePolicySyncCRDDeclaresEveryGoField fails when a JSON field is added to or removed
// from a type without regenerating; the other tests pin the enums, limits, defaults, patterns
// and the text of the CEL rules. A marker change they do not pin can still leave a stale CRD
// unnoticed, so always regenerate after changing a marker.

// +k8s:deepcopy-gen=package
// +k8s:defaulter-gen=TypeMeta
// +groupName=cns.vmware.com
// +kubebuilder:object:generate=true

package v1alpha1
