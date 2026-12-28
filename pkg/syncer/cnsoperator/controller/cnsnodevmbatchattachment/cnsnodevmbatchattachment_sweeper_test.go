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

package cnsnodevmbatchattachment

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
)

// sweeperInstance returns an instance with the given Ready condition. ready == nil means the
// instance has no Ready condition at all, as one that was never reconciled.
func sweeperInstance(name string, ready *metav1.Condition) v1alpha1.CnsNodeVMBatchAttachment {
	instance := v1alpha1.CnsNodeVMBatchAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace},
	}
	if ready != nil {
		instance.Status.Conditions = []metav1.Condition{*ready}
	}
	return instance
}

// sweeperReadyCondition returns a Ready condition with the given status, that last changed at ts.
func sweeperReadyCondition(status metav1.ConditionStatus, ts time.Time) *metav1.Condition {
	return &metav1.Condition{
		Type:               v1alpha1.ConditionReady,
		Status:             status,
		Reason:             "Testing",
		LastTransitionTime: metav1.NewTime(ts),
	}
}

func TestInstancesToRetrySkipsReadyInstances(t *testing.T) {
	now := time.Now()
	items := []v1alpha1.CnsNodeVMBatchAttachment{
		sweeperInstance("ready", sweeperReadyCondition(metav1.ConditionTrue, now)),
		sweeperInstance("failed", sweeperReadyCondition(metav1.ConditionFalse, now)),
		sweeperInstance("never-reconciled", nil),
	}

	retry := instancesToRetry(items, 0)

	names := make([]string, 0, len(retry))
	for _, instance := range retry {
		names = append(names, instance.Name)
	}
	// never-reconciled has no Ready condition, so it sorts before the one that failed just now.
	assert.Equal(t, []string{"never-reconciled", "failed"}, names,
		"only instances that are not Ready are retried")
}

func TestInstancesToRetryPutsTheLongestStuckFirst(t *testing.T) {
	now := time.Now()
	items := []v1alpha1.CnsNodeVMBatchAttachment{
		sweeperInstance("stuck-1h", sweeperReadyCondition(metav1.ConditionFalse, now.Add(-time.Hour))),
		sweeperInstance("stuck-20h", sweeperReadyCondition(metav1.ConditionFalse, now.Add(-20*time.Hour))),
		sweeperInstance("stuck-1m", sweeperReadyCondition(metav1.ConditionFalse, now.Add(-time.Minute))),
	}

	retry := instancesToRetry(items, 0)

	require.Len(t, retry, 3)
	assert.Equal(t, "stuck-20h", retry[0].Name, "the instance stuck longest is retried first")
	assert.Equal(t, "stuck-1h", retry[1].Name)
	assert.Equal(t, "stuck-1m", retry[2].Name)
}

func TestInstancesToRetryCapsOnePass(t *testing.T) {
	now := time.Now()
	var items []v1alpha1.CnsNodeVMBatchAttachment
	for i := range 10 {
		// The later the name, the longer it has been stuck, so the cap must keep the last ones.
		items = append(items, sweeperInstance(
			string(rune('a'+i)), sweeperReadyCondition(metav1.ConditionFalse, now.Add(-time.Duration(i)*time.Hour))))
	}

	retry := instancesToRetry(items, 3)

	require.Len(t, retry, 3, "a pass enqueues at most maxPerPass instances")
	assert.Equal(t, []string{"j", "i", "h"},
		[]string{retry[0].Name, retry[1].Name, retry[2].Name},
		"the cap keeps the instances stuck longest, not an arbitrary three")
}

// newSweeperTestScheme returns a scheme that knows CnsNodeVMBatchAttachment.
func newSweeperTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	gv := schema.GroupVersion{Group: "cns.vmware.com", Version: "v1alpha1"}
	s := runtime.NewScheme()
	s.AddKnownTypes(gv, &v1alpha1.CnsNodeVMBatchAttachment{}, &v1alpha1.CnsNodeVMBatchAttachmentList{})
	metav1.AddToGroupVersion(s, gv)
	return s
}

func TestSweepEnqueuesOnlyInstancesThatAreNotReady(t *testing.T) {
	now := time.Now()
	s := newSweeperTestScheme(t)
	stuck := sweeperInstance("stuck", sweeperReadyCondition(metav1.ConditionFalse, now.Add(-20*time.Hour)))
	healthy := sweeperInstance("healthy", sweeperReadyCondition(metav1.ConditionTrue, now))
	cacheReader := fake.NewClientBuilder().WithScheme(s).WithObjects(&stuck, &healthy).Build()

	// Buffered, so sweep does not block on a consumer.
	events := make(chan event.TypedGenericEvent[client.Object], 10)
	sweeper := newRetrySweeper(cacheReader, events)

	sent := sweeper.sweep(context.TODO())

	assert.Equal(t, 1, sent)
	require.Len(t, events, 1)
	got := <-events
	assert.Equal(t, "stuck", got.Object.GetName(), "the healthy instance is not requeued")
	assert.Equal(t, testNamespace, got.Object.GetNamespace())
}

func TestSweepEnqueuesNothingWhenEveryInstanceIsReady(t *testing.T) {
	s := newSweeperTestScheme(t)
	healthy := sweeperInstance("healthy", sweeperReadyCondition(metav1.ConditionTrue, time.Now()))
	cacheReader := fake.NewClientBuilder().WithScheme(s).WithObjects(&healthy).Build()

	events := make(chan event.TypedGenericEvent[client.Object], 10)
	sweeper := newRetrySweeper(cacheReader, events)

	assert.Equal(t, 0, sweeper.sweep(context.TODO()))
	assert.Empty(t, events, "a healthy cluster costs no requeue")
}

// failingListReader fails every List, as the cache would while it is not synced.
type failingListReader struct {
	client.Reader
}

func (failingListReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("cache is not ready")
}

func TestSweepSurvivesAListFailure(t *testing.T) {
	events := make(chan event.TypedGenericEvent[client.Object], 10)
	sweeper := newRetrySweeper(failingListReader{}, events)

	assert.Equal(t, 0, sweeper.sweep(context.TODO()), "a failed list is logged, not fatal")
	assert.Empty(t, events)
}

func TestSweepStopsWhenTheContextIsCancelled(t *testing.T) {
	s := newSweeperTestScheme(t)
	stuck := sweeperInstance("stuck", sweeperReadyCondition(metav1.ConditionFalse, time.Now()))
	cacheReader := fake.NewClientBuilder().WithScheme(s).WithObjects(&stuck).Build()

	// Unbuffered and never read, so the send blocks until the context is cancelled.
	events := make(chan event.TypedGenericEvent[client.Object])
	sweeper := newRetrySweeper(cacheReader, events)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	assert.Equal(t, 0, sweeper.sweep(ctx), "a cancelled sweep does not block on the channel")
}

func TestRetrySweeperRunsOnTheLeaderOnly(t *testing.T) {
	assert.True(t, newRetrySweeper(nil, nil).NeedLeaderElection(),
		"only the leader runs the controller that consumes the events")
}

func TestStartSweepsUntilTheContextIsCancelled(t *testing.T) {
	s := newSweeperTestScheme(t)
	stuck := sweeperInstance("stuck", sweeperReadyCondition(metav1.ConditionFalse, time.Now()))
	cacheReader := fake.NewClientBuilder().WithScheme(s).WithObjects(&stuck).Build()

	events := make(chan event.TypedGenericEvent[client.Object], 10)
	sweeper := newRetrySweeper(cacheReader, events)
	sweeper.interval = time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sweeper.Start(ctx) }()

	// Wait for the first pass to enqueue the stuck instance.
	select {
	case got := <-events:
		assert.Equal(t, "stuck", got.Object.GetName())
	case <-time.After(10 * time.Second):
		t.Fatal("the sweep did not run")
	}

	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err, "Start returns nil when the context is cancelled")
	case <-time.After(10 * time.Second):
		t.Fatal("Start did not return after the context was cancelled")
	}
}
