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

package attachbackfill

import (
	"context"
	"strconv"
	"testing"
	"time"

	snapv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fakesnapshot"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

func newSnapshot(ns, name string, pvc *string, ready *bool) *snapv1.VolumeSnapshot {
	vs := &snapv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       snapv1.VolumeSnapshotSpec{Source: snapv1.VolumeSnapshotSource{PersistentVolumeClaimName: pvc}},
	}
	if ready != nil {
		vs.Status = &snapv1.VolumeSnapshotStatus{ReadyToUse: ready}
	}
	return vs
}

func TestPVCKeyForSnapshot(t *testing.T) {
	deleting := newSnapshot("ns1", "s", ptr.To("pvc"), nil)
	deleting.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	tests := []struct {
		name        string
		vs          *snapv1.VolumeSnapshot
		wantNew     bool
		wantPending bool
	}{
		{"new snapshot", newSnapshot("ns1", "s", ptr.To("pvc"), nil), true, true},
		{"not ready", newSnapshot("ns1", "s", ptr.To("pvc"), ptr.To(false)), true, true},
		{"ready", newSnapshot("ns1", "s", ptr.To("pvc"), ptr.To(true)), true, false},
		{"pre-provisioned", newSnapshot("ns1", "s", nil, nil), false, false},
		{"empty claim name", newSnapshot("ns1", "s", ptr.To(""), nil), false, false},
		{"deleting", deleting, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k, ok := pvcKeyForNewSnapshot(tt.vs)
			assert.Equal(t, tt.wantNew, ok)
			if ok {
				assert.Equal(t, types.NamespacedName{Namespace: "ns1", Name: "pvc"}, k)
			}
			_, ok = pvcKeyForPendingSnapshot(tt.vs)
			assert.Equal(t, tt.wantPending, ok)
		})
	}
}

// pagedListReactor serves the given pages one per list call, in order. The fake clientset does not
// hand the continue token to the reactor, so the call order stands in for it.
func pagedListReactor(pages []*snapv1.VolumeSnapshotList, calls *int) k8stesting.ReactionFunc {
	return func(k8stesting.Action) (bool, runtime.Object, error) {
		page := pages[min(*calls, len(pages)-1)]
		*calls++
		return true, page, nil
	}
}

func TestScanPendingFollowsPagesAndFilters(t *testing.T) {
	ctx := logger.NewContextWithLogger(context.Background())
	client := fakesnapshot.NewClientset()
	pages := []*snapv1.VolumeSnapshotList{
		{
			ListMeta: metav1.ListMeta{Continue: "next"},
			Items: []snapv1.VolumeSnapshot{
				*newSnapshot("ns1", "s1", ptr.To("pvc-a"), nil),
				*newSnapshot("ns1", "s2", ptr.To("pvc-b"), ptr.To(true)),
			},
		},
		{
			ListMeta: metav1.ListMeta{ResourceVersion: "42"},
			Items: []snapv1.VolumeSnapshot{
				*newSnapshot("ns2", "s3", ptr.To("pvc-c"), ptr.To(false)),
				*newSnapshot("ns2", "s4", nil, nil),
			},
		},
	}
	var calls int
	client.PrependReactor("list", "volumesnapshots", pagedListReactor(pages, &calls))

	q := NewQueue()
	feed := newSnapshotFeed(client, q, nil)
	rv, err := feed.scanPending(ctx)
	require.NoError(t, err)

	assert.Equal(t, "42", rv)
	assert.Equal(t, 2, calls, "the scan follows the continue token to the second page")
	assert.Equal(t, []types.NamespacedName{
		{Namespace: "ns1", Name: "pvc-a"},
		{Namespace: "ns2", Name: "pvc-c"},
	}, drain(t, q))
}

// TestNewSnapshotMovesPVCToFrontOfQueue checks that a VolumeSnapshot created after the feed started
// puts its PVC ahead of the PVCs already waiting in the background tier.
func TestNewSnapshotMovesPVCToFrontOfQueue(t *testing.T) {
	ctx, cancel := context.WithCancel(logger.NewContextWithLogger(context.Background()))
	defer cancel()

	client := fakesnapshot.NewClientset()
	client.PrependReactor("list", "volumesnapshots", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &snapv1.VolumeSnapshotList{ListMeta: metav1.ListMeta{ResourceVersion: "7"}}, nil
	})
	// The watch is established asynchronously, so the test waits for the feed to ask for it.
	watchers := make(chan *watch.RaceFreeFakeWatcher, 1)
	client.PrependWatchReactor("volumesnapshots", func(k8stesting.Action) (bool, watch.Interface, error) {
		w := watch.NewRaceFreeFake()
		select {
		case watchers <- w:
		default:
		}
		return true, w, nil
	})

	q := NewQueue()
	for _, name := range []string{"pvc-1", "pvc-2", "pvc-3"} {
		q.AddBackground(types.NamespacedName{Namespace: "ns1", Name: name})
	}
	feed := newSnapshotFeed(client, q, nil)
	done := make(chan error, 1)
	go func() { done <- feed.Start(ctx) }()

	var watcher *watch.RaceFreeFakeWatcher
	select {
	case watcher = <-watchers:
	case <-time.After(5 * time.Second):
		t.Fatal("the feed did not start a watch")
	}

	// A snapshot of a PVC that is already queued in the background is promoted. A snapshot of a PVC
	// that is not queued yet is queued at the front.
	// The retry watcher needs a resource version on every event, as the API server provides.
	for i, vs := range []*snapv1.VolumeSnapshot{
		newSnapshot("ns1", "snap-3", ptr.To("pvc-3"), nil),
		newSnapshot("ns1", "snap-new", ptr.To("pvc-new"), nil),
		newSnapshot("ns1", "snap-pre", nil, nil),
	} {
		vs.ResourceVersion = strconv.Itoa(8 + i)
		watcher.Add(vs)
	}

	require.Eventually(t, func() bool {
		p, _ := q.Len()
		return p == 2
	}, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, []types.NamespacedName{
		{Namespace: "ns1", Name: "pvc-3"},
		{Namespace: "ns1", Name: "pvc-new"},
		{Namespace: "ns1", Name: "pvc-1"},
		{Namespace: "ns1", Name: "pvc-2"},
	}, drain(t, q))

	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after the context was cancelled")
	}
}

// TestExpiredScanBacksOff checks that a scan whose continue token keeps expiring waits longer each
// time, instead of listing every VolumeSnapshot again at once.
func TestExpiredScanBacksOff(t *testing.T) {
	client := fakesnapshot.NewClientset()
	lists := 0
	client.PrependReactor("list", "volumesnapshots", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists++
		return true, nil, apierrors.NewResourceExpired("continue token expired")
	})
	feed := newSnapshotFeed(client, NewQueue(), nil)
	feed.minRetryDelay = 5 * time.Millisecond
	feed.maxRetryDelay = time.Hour

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.NoError(t, feed.Start(ctx))
	// Delays of 5, 10, 20, 40, 80 and 160ms allow about six scans in 300ms.
	assert.LessOrEqual(t, lists, 8)
}

// TestFailingWatchBacksOff checks that a watch that fails right after each successful scan waits
// longer each time, instead of listing every VolumeSnapshot again every retry.
func TestFailingWatchBacksOff(t *testing.T) {
	client := fakesnapshot.NewClientset()
	watches := 0
	client.PrependWatchReactor("volumesnapshots", func(k8stesting.Action) (bool, watch.Interface, error) {
		watches++
		w := watch.NewRaceFreeFake()
		w.Error(&apierrors.NewResourceExpired("resource version too old").ErrStatus)
		return true, w, nil
	})
	feed := newSnapshotFeed(client, NewQueue(), nil)
	feed.minRetryDelay = 5 * time.Millisecond
	feed.maxRetryDelay = time.Hour

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.NoError(t, feed.Start(ctx))
	// Delays of 5, 10, 20, 40, 80 and 160ms allow about six scans and watches in 300ms. Without the
	// growing delay there would be one every 5ms.
	assert.LessOrEqual(t, watches, 8)
}

func TestSnapshotFeedStopsWhenBackfillFinishes(t *testing.T) {
	finished := make(chan struct{})
	feed := newSnapshotFeed(fakesnapshot.NewClientset(), NewQueue(), finished)
	done := make(chan error, 1)
	go func() { done <- feed.Start(logger.NewContextWithLogger(context.Background())) }()

	close(finished)

	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the feed did not stop after the backfill finished")
	}
}
