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
	"os"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	eventComponent = "vsphere-csi-api-gate"
	podNameEnv     = "POD_NAME"
	podNamespace   = "POD_NAMESPACE"
	podUIDEnv      = "POD_UID"
)

// eventWriteTimeout bounds writing one Event, so an unreachable API server cannot stall the gate.
var eventWriteTimeout = 5 * time.Second

// Recorder publishes progress of the wait as Kubernetes Events.
type Recorder interface {
	// Warning records a Warning Event with the given reason and message.
	Warning(reason, message string)
	// Normal records a Normal Event with the given reason and message.
	Normal(reason, message string)
}

type noopRecorder struct{}

func (noopRecorder) Warning(string, string) {}
func (noopRecorder) Normal(string, string)  {}

// NewNoopRecorder returns a Recorder that drops every Event.
func NewNoopRecorder() Recorder {
	return noopRecorder{}
}

// podRecorder writes each Event to the API server before returning. The process exits as soon as
// the wait ends, so an asynchronous record.EventBroadcaster would usually lose the last Events,
// and those are the ones that say why the gate passed or gave up. Wait already limits repeated
// Events, so the broadcaster's aggregation is not needed.
type podRecorder struct {
	client kubernetes.Interface
	pod    v1.ObjectReference
}

// NewPodRecorder returns a Recorder that attaches Events to the pod named by the
// POD_NAME, POD_NAMESPACE and POD_UID environment variables, which the manifest
// fills from the downward API. When they are not set, as in a local run, it
// returns a no-op Recorder. The pod is never fetched.
func NewPodRecorder(client kubernetes.Interface) Recorder {
	name, namespace := os.Getenv(podNameEnv), os.Getenv(podNamespace)
	if name == "" || namespace == "" {
		return NewNoopRecorder()
	}
	return &podRecorder{
		client: client,
		pod: v1.ObjectReference{
			Kind:       "Pod",
			APIVersion: "v1",
			Name:       name,
			Namespace:  namespace,
			UID:        types.UID(os.Getenv(podUIDEnv)),
		},
	}
}

func (r *podRecorder) Warning(reason, message string) {
	r.write(v1.EventTypeWarning, reason, message)
}

func (r *podRecorder) Normal(reason, message string) {
	r.write(v1.EventTypeNormal, reason, message)
}

// write creates the Event and waits for the API server's answer. A failure is logged and
// otherwise ignored: Events only report progress, so they must not change the gate's result.
func (r *podRecorder) write(eventType, reason, message string) {
	ctx, cancel := context.WithTimeout(context.Background(), eventWriteTimeout)
	defer cancel()
	now := metav1.Now()
	event := &v1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s.%x", r.pod.Name, now.UnixNano()),
			Namespace: r.pod.Namespace,
		},
		InvolvedObject:      r.pod,
		Reason:              reason,
		Message:             message,
		Type:                eventType,
		Source:              v1.EventSource{Component: eventComponent},
		FirstTimestamp:      now,
		LastTimestamp:       now,
		Count:               1,
		ReportingController: eventComponent,
		ReportingInstance:   r.pod.Name,
	}
	if _, err := r.client.CoreV1().Events(r.pod.Namespace).Create(ctx, event, metav1.CreateOptions{}); err != nil {
		logger.GetLogger(ctx).Warnf("API gate: failed to record %s Event %s: %v", eventType, reason, err)
	}
}
