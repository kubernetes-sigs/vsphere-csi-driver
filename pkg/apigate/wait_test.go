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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	discoveryfake "k8s.io/client-go/discovery/fake"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	restclient "k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
)

type recordedEvent struct {
	warning bool
	reason  string
	message string
}

type fakeRecorder struct {
	mu     sync.Mutex
	events []recordedEvent
}

func (r *fakeRecorder) add(e recordedEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}
func (r *fakeRecorder) Warning(reason, message string) { r.add(recordedEvent{true, reason, message}) }
func (r *fakeRecorder) Normal(reason, message string)  { r.add(recordedEvent{false, reason, message}) }

func (r *fakeRecorder) count(reason string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.events {
		if e.reason == reason {
			n++
		}
	}
	return n
}

var (
	listGVR = schema.GroupVersionResource{Group: "example.com", Version: "v1", Resource: "widgets"}
	discGVR = schema.GroupVersionResource{Group: "other.example.com", Version: "v2", Resource: "gadgets"}
)

func fastTimings(t *testing.T) {
	t.Helper()
	oldInitial, oldMax, oldRepeat := initialRetryDelay, maxRetryDelay, eventRepeatInterval
	initialRetryDelay, maxRetryDelay = time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() {
		initialRetryDelay, maxRetryDelay, eventRepeatInterval = oldInitial, oldMax, oldRepeat
	})
}

func newClients(listErr func() error, served bool) (*dynamicfake.FakeDynamicClient, *discoveryfake.FakeDiscovery) {
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{listGVR: "WidgetList"})
	dyn.PrependReactor("list", "widgets", func(clienttesting.Action) (bool, runtime.Object, error) {
		if err := listErr(); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	})

	disc := &discoveryfake.FakeDiscovery{Fake: &clienttesting.Fake{}}
	if served {
		disc.Resources = []*metav1.APIResourceList{{
			GroupVersion: discGVR.GroupVersion().String(),
			APIResources: []metav1.APIResource{{Name: discGVR.Resource}},
		}}
	}
	return dyn, disc
}

func testRequirements() []Requirement {
	return []Requirement{
		{GVR: listGVR, Check: ListCheck, Reason: "widget handling"},
		{GVR: discGVR, Check: DiscoveryCheck, Reason: "gadget handling"},
	}
}

func TestWaitAllServed(t *testing.T) {
	fastTimings(t)
	dyn, disc := newClients(func() error { return nil }, true)
	rec := &fakeRecorder{}

	if err := Wait(context.Background(), dyn, disc, testRequirements(), rec); err != nil {
		t.Fatalf("Wait returned error: %v", err)
	}
	if rec.count(reasonReady) != 1 || rec.count(reasonWaiting) != 0 {
		t.Errorf("unexpected events: %+v", rec.events)
	}
}

func TestWaitRecoversAfterFailures(t *testing.T) {
	gr := schema.GroupResource{Group: "example.com", Resource: "widgets"}
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"not found", apierrors.NewNotFound(gr, ""), "version not served"},
		{"no match", &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "example.com", Kind: "Widget"}},
			"version not served"},
		{"forbidden", apierrors.NewForbidden(gr, "", errors.New("denied")), "forbidden"},
		{"conversion webhook", apierrors.NewInternalError(errors.New("conversion webhook for x failed")),
			"conversion webhook failing"},
		{"other", errors.New("connection refused"), "connection refused"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fastTimings(t)
			failuresLeft := 3
			dyn, disc := newClients(func() error {
				if failuresLeft > 0 {
					failuresLeft--
					return tc.err
				}
				return nil
			}, true)
			rec := &fakeRecorder{}

			if err := Wait(context.Background(), dyn, disc, testRequirements()[:1], rec); err != nil {
				t.Fatalf("Wait returned error: %v", err)
			}
			if failuresLeft != 0 {
				t.Errorf("expected all failures to be consumed, %d left", failuresLeft)
			}
			if rec.count(reasonWaiting) != 1 || rec.count(reasonReady) != 1 {
				t.Fatalf("unexpected events: %+v", rec.events)
			}
			if msg := rec.events[0].message; !strings.Contains(msg, tc.want) ||
				!strings.Contains(msg, "widget handling") {
				t.Errorf("event message %q should contain %q and the reason of the requirement", msg, tc.want)
			}
		})
	}
}

func TestWaitDiscoveryMissing(t *testing.T) {
	fastTimings(t)
	dyn, disc := newClients(func() error { return nil }, false)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := Wait(ctx, dyn, disc, testRequirements(), &fakeRecorder{})
	if err == nil {
		t.Fatal("expected an error when the group version is not served")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error should wrap the context error: %v", err)
	}
	if !strings.Contains(err.Error(), "other.example.com/v2, Resource=gadgets") {
		t.Errorf("error should name the missing resource: %v", err)
	}
	if strings.Contains(err.Error(), "Resource=widgets") {
		t.Errorf("error should not name a resource that is usable: %v", err)
	}
}

func TestWaitTimeoutNamesFailingEntries(t *testing.T) {
	fastTimings(t)
	dyn, disc := newClients(func() error {
		return apierrors.NewNotFound(schema.GroupResource{Group: "example.com", Resource: "widgets"}, "")
	}, true)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := Wait(ctx, dyn, disc, testRequirements(), &fakeRecorder{})
	if err == nil || !strings.Contains(err.Error(), "example.com/v1, Resource=widgets") {
		t.Fatalf("expected an error naming the failing resource, got %v", err)
	}
}

func TestWaitDeduplicatesEvents(t *testing.T) {
	fastTimings(t)
	eventRepeatInterval = time.Hour
	attempts := 0
	dyn, disc := newClients(func() error {
		attempts++
		if attempts < 6 {
			return errors.New("connection refused")
		}
		return nil
	}, true)
	rec := &fakeRecorder{}

	if err := Wait(context.Background(), dyn, disc, testRequirements()[:1], rec); err != nil {
		t.Fatalf("Wait returned error: %v", err)
	}
	if got := rec.count(reasonWaiting); got != 1 {
		t.Errorf("expected one WaitingForAPI event for an unchanged failure, got %d", got)
	}
}

func TestWaitSendsEventAgainWhenReasonChanges(t *testing.T) {
	fastTimings(t)
	eventRepeatInterval = time.Hour
	attempts := 0
	dyn, disc := newClients(func() error {
		attempts++
		switch {
		case attempts < 3:
			return errors.New("connection refused")
		case attempts < 5:
			return apierrors.NewNotFound(schema.GroupResource{Group: "example.com", Resource: "widgets"}, "")
		}
		return nil
	}, true)
	rec := &fakeRecorder{}

	if err := Wait(context.Background(), dyn, disc, testRequirements()[:1], rec); err != nil {
		t.Fatalf("Wait returned error: %v", err)
	}
	if got := rec.count(reasonWaiting); got != 2 {
		t.Errorf("expected one WaitingForAPI event per distinct reason, got %d", got)
	}
}

func TestWaitCanceledContext(t *testing.T) {
	fastTimings(t)
	dyn, disc := newClients(func() error { return errors.New("down") }, true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := Wait(ctx, dyn, disc, testRequirements()[:1], &fakeRecorder{}); !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got %v", err)
	}
}

func TestCheckStringNamesTheCheck(t *testing.T) {
	if ListCheck.String() != "list" || DiscoveryCheck.String() != "discovery" {
		t.Errorf("unexpected names: %q, %q", ListCheck.String(), DiscoveryCheck.String())
	}
}

func TestDiscoveryFailsWhenTheVersionIsServedWithoutTheResource(t *testing.T) {
	_, disc := newClients(func() error { return nil }, false)
	disc.Resources = []*metav1.APIResourceList{{
		GroupVersion: discGVR.GroupVersion().String(),
		APIResources: []metav1.APIResource{{Name: "somethingelse"}},
	}}
	err := checkDiscovery(context.Background(), disc, discGVR)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected NotFound, got %v", err)
	}
	if got := classify(err); got != "version not served" {
		t.Errorf("unexpected classification %q", got)
	}
}

func TestServed(t *testing.T) {
	gv := discGVR.GroupVersion().String()
	tests := []struct {
		name      string
		resources []*metav1.APIResourceList
		discErr   error
		want      bool
		wantErr   bool
	}{
		{name: "group version not served", want: false},
		{name: "served without the resource", want: false, resources: []*metav1.APIResourceList{{
			GroupVersion: gv, APIResources: []metav1.APIResource{{Name: "somethingelse"}}}}},
		{name: "resource served", want: true, resources: []*metav1.APIResourceList{{
			GroupVersion: gv, APIResources: []metav1.APIResource{{Name: discGVR.Resource}}}}},
		{name: "discovery fails", discErr: errors.New("connection refused"), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			disc := &discoveryfake.FakeDiscovery{Fake: &clienttesting.Fake{}}
			disc.Resources = tt.resources
			if tt.discErr != nil {
				disc.PrependReactor("*", "*", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, tt.discErr
				})
			}
			got, err := Served(context.Background(), disc, discGVR)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Errorf("Served = %v, want %v", got, tt.want)
			}
		})
	}
}

// A discovery request must end when its context does, even if the API server never answers.
func TestDiscoveryHonorsContextDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()
	disc := discovery.NewDiscoveryClientForConfigOrDie(&restclient.Config{Host: srv.URL})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := checkDiscovery(ctx, disc, discGVR); err == nil {
		t.Fatal("expected an error when the request outlives its context")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("discovery ignored the context deadline, took %v", elapsed)
	}
}

// Once the gate's context has ended, checkAll reports every requirement without calling the API server.
func TestCheckAllStopsAfterContextEnds(t *testing.T) {
	dyn, disc := newClients(func() error { return nil }, true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	failures := checkAll(ctx, dyn, disc, testRequirements())
	if len(failures) != len(testRequirements()) {
		t.Fatalf("expected %d failures, got %d", len(testRequirements()), len(failures))
	}
	if n := len(dyn.Actions()) + len(disc.Actions()); n != 0 {
		t.Errorf("expected no API calls after the context ended, got %d", n)
	}
}
