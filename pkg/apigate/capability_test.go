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
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const testCapability = "supports_test_feature"

func capabilitiesObject(activated bool) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": capabilitiesGVR.GroupVersion().String(),
		"kind":       "Capabilities",
		"metadata":   map[string]interface{}{"name": capabilitiesName},
		"status": map[string]interface{}{
			"supervisor": map[string]interface{}{
				testCapability: map[string]interface{}{"activated": activated},
			},
		},
	}}
}

func gatedRequirements() []Requirement {
	return []Requirement{{GVR: discGVR, Check: DiscoveryCheck, Reason: "gadget handling",
		Capability: testCapability}}
}

func TestCapabilityGatedEntryIsSkippedWhenNotActivated(t *testing.T) {
	cases := map[string][]runtime.Object{
		"capability inactive": {capabilitiesObject(false)},
		"no Capabilities CR":  nil,
		"capability not listed": {&unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": capabilitiesGVR.GroupVersion().String(),
			"kind":       "Capabilities",
			"metadata":   map[string]interface{}{"name": capabilitiesName},
		}}},
	}
	for name, objects := range cases {
		t.Run(name, func(t *testing.T) {
			dyn, disc := newClients(func() error { return nil }, false)
			for _, o := range objects {
				if err := dyn.Tracker().Create(capabilitiesGVR, o, ""); err != nil {
					t.Fatal(err)
				}
			}
			if failures := checkAll(context.Background(), dyn, disc, gatedRequirements()); len(failures) != 0 {
				t.Errorf("expected the entry to be skipped, got %v", failures)
			}
		})
	}
}

func TestCapabilityGatedEntryIsRequiredWhenActivated(t *testing.T) {
	dyn, disc := newClients(func() error { return nil }, false)
	if err := dyn.Tracker().Create(capabilitiesGVR, capabilitiesObject(true), ""); err != nil {
		t.Fatal(err)
	}
	failures := checkAll(context.Background(), dyn, disc, gatedRequirements())
	if len(failures) != 1 {
		t.Fatalf("expected the entry to be required, got %v", failures)
	}

	dyn, disc = newClients(func() error { return nil }, true)
	if err := dyn.Tracker().Create(capabilitiesGVR, capabilitiesObject(true), ""); err != nil {
		t.Fatal(err)
	}
	if failures := checkAll(context.Background(), dyn, disc, gatedRequirements()); len(failures) != 0 {
		t.Errorf("served resource should pass, got %v", failures)
	}
}

func TestCapabilityReadErrorIsAFailureNotASkip(t *testing.T) {
	dyn, disc := newClients(func() error { return nil }, true)
	dyn.PrependReactor("get", "capabilities", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("connection refused")
	})
	failures := checkAll(context.Background(), dyn, disc, gatedRequirements())
	if len(failures) != 1 || !strings.Contains(failures[0].reason, "cannot read capability") {
		t.Errorf("expected a capability read failure, got %v", failures)
	}
}

func TestCapabilityIsReadOncePerPass(t *testing.T) {
	dyn, disc := newClients(func() error { return nil }, true)
	gets := 0
	dyn.PrependReactor("get", "capabilities", func(clienttesting.Action) (bool, runtime.Object, error) {
		gets++
		return false, nil, nil
	})
	reqs := append(gatedRequirements(), gatedRequirements()...)
	checkAll(context.Background(), dyn, disc, reqs)
	if gets != 1 {
		t.Errorf("expected one read of the Capabilities resource, got %d", gets)
	}
}

func TestMalformedCapabilityStatusIsAFailure(t *testing.T) {
	dyn, disc := newClients(func() error { return nil }, true)
	bad := capabilitiesObject(true)
	bad.Object["status"] = map[string]interface{}{
		"supervisor": map[string]interface{}{
			testCapability: map[string]interface{}{"activated": "yes"},
		},
	}
	if err := dyn.Tracker().Create(capabilitiesGVR, bad, ""); err != nil {
		t.Fatal(err)
	}
	failures := checkAll(context.Background(), dyn, disc, gatedRequirements())
	if len(failures) != 1 || !strings.Contains(failures[0].reason, "cannot read capability") {
		t.Errorf("expected a failure for a malformed status, got %v", failures)
	}
}
