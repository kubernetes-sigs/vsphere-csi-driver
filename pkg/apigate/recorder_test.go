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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestNewPodRecorderWithoutPodEnvIsNoop(t *testing.T) {
	t.Setenv(podNameEnv, "")
	t.Setenv(podNamespace, "")
	client := fake.NewSimpleClientset()

	rec := NewPodRecorder(client)
	if _, ok := rec.(noopRecorder); !ok {
		t.Fatalf("expected a no-op recorder, got %T", rec)
	}
	rec.Warning("Reason", "message")
	rec.Normal("Reason", "message")
	if len(client.Actions()) != 0 {
		t.Errorf("a no-op recorder must not call the API server: %v", client.Actions())
	}
}

func TestNewPodRecorderAttachesEventsToThePod(t *testing.T) {
	t.Setenv(podNameEnv, "vsphere-csi-controller-abc")
	t.Setenv(podNamespace, "vmware-system-csi")
	t.Setenv(podUIDEnv, "pod-uid-1")
	client := fake.NewSimpleClientset()

	rec := NewPodRecorder(client)
	rec.Warning(reasonWaiting, "zones is not usable")
	rec.Normal(reasonReady, "all usable")

	// Events are written before Warning and Normal return, so they are there at once.
	list, err := client.CoreV1().Events("vmware-system-csi").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("listing Events: %v", err)
	}
	events := list.Items
	if len(events) != 2 {
		t.Fatalf("expected two Events, got %d", len(events))
	}
	types := map[string]string{}
	for _, e := range events {
		if e.InvolvedObject.Kind != "Pod" || e.InvolvedObject.Name != "vsphere-csi-controller-abc" ||
			string(e.InvolvedObject.UID) != "pod-uid-1" {
			t.Errorf("Event is attached to the wrong object: %+v", e.InvolvedObject)
		}
		if e.Source.Component != eventComponent {
			t.Errorf("unexpected Event source %q", e.Source.Component)
		}
		types[e.Reason] = e.Type
	}
	if types[reasonWaiting] != corev1.EventTypeWarning || types[reasonReady] != corev1.EventTypeNormal {
		t.Errorf("unexpected Event types: %v", types)
	}
}

func TestNoopRecorderAcceptsEverything(t *testing.T) {
	rec := NewNoopRecorder()
	rec.Warning("a", "b")
	rec.Normal("a", "b")
}

// A failed Event write is logged and ignored: it must not panic or change the gate's result.
func TestPodRecorderIgnoresWriteFailures(t *testing.T) {
	t.Setenv(podNameEnv, "vsphere-csi-controller-abc")
	t.Setenv(podNamespace, "vmware-system-csi")
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "events", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("api server unavailable")
	})

	rec := NewPodRecorder(client)
	rec.Warning(reasonWaiting, "zones is not usable")
	if len(client.Actions()) != 1 {
		t.Errorf("expected one create attempt, got %v", client.Actions())
	}
}
