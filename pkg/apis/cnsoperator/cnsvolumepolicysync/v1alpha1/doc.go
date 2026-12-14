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
//	controller-gen object paths=./pkg/apis/cnsoperator/cnsvolumepolicysync/...
//	controller-gen crd paths=./pkg/apis/cnsoperator/cnsvolumepolicysync/... \
//	    output:crd:dir=pkg/apis/cnsoperator/config
//
// TestCnsVolumePolicySyncCRDsPassAPIServerValidation and the other tests in that directory
// validate the embedded YAML, so a stale CRD fails the unit tests.

// +k8s:deepcopy-gen=package
// +k8s:defaulter-gen=TypeMeta
// +groupName=cns.vmware.com
// +kubebuilder:object:generate=true

package v1alpha1
