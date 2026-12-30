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

package storagepool

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vmware/govmomi/find"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const testHint = spTypePrefix + "vsan," + spTypePrefix + "vsan-sna"

func newWatchTestSC(annotations map[string]string) *storagev1.StorageClass {
	return &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: "sc1", Annotations: annotations},
		Provisioner: "csi.vsphere.vmware.com",
		Parameters:  map[string]string{"storagePolicyID": "p1"},
	}
}

// newTestWatch returns a StorageClassWatch that has sc1 in its cache, compatible with a vSAN pool
// and two vSAN SNA pools, together with its fake clientset and event source. Call it, and start
// watchStorageClass, inside a synctest bubble.
func newTestWatch() (*StorageClassWatch, *fake.Clientset, *watch.FakeWatcher) {
	spController := &SpController{}
	for dsMoid, dsType := range map[string]string{"ds-1": "vsan", "ds-1-n1": "vsan-sna", "ds-1-n2": "vsan-sna"} {
		spController.intendedStateMap.Store(dsMoid,
			&intendedState{dsType: spTypePrefix + dsType, compatSC: []string{"sc1"}})
	}
	clientset := fake.NewSimpleClientset(newWatchTestSC(nil))
	events := watch.NewFake()
	w := &StorageClassWatch{
		scWatch:        events,
		clientset:      clientset,
		spController:   spController,
		policyToScMap:  map[string]map[string]*storagev1.StorageClass{"p1": {"sc1": newWatchTestSC(nil)}},
		refreshCache:   func(context.Context) error { return nil },
		refreshBackoff: newRefreshBackoff(),
		retryRequested: make(chan struct{}, 1),
		hintDue:        make(map[string]time.Time),
		hintRestored:   make(map[string]time.Time),
	}
	return w, clientset, events
}

func countPatches(clientset *fake.Clientset) int {
	n := 0
	for _, a := range clientset.Actions() {
		if a.GetVerb() == "patch" {
			n++
		}
	}
	return n
}

// stripHint acts as another writer that replaces sc1 with a version without the hint.
func stripHint(t *testing.T, clientset *fake.Clientset, events *watch.FakeWatcher) {
	t.Helper()
	sc := newWatchTestSC(nil)
	if _, err := clientset.StorageV1().StorageClasses().Update(t.Context(), sc, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	events.Modify(sc)
	synctest.Wait()
}

func assertHint(t *testing.T, clientset *fake.Clientset, want string) {
	t.Helper()
	sc, err := clientset.StorageV1().StorageClasses().Get(t.Context(), "sc1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := sc.Annotations[spTypeAnnotationKey]; got != want {
		t.Fatalf("expected hint %q, got %q", want, got)
	}
}

func TestMissingHintIsRestoredWithoutRefresh(t *testing.T) {
	for _, eventType := range []watch.EventType{watch.Added, watch.Modified} {
		t.Run(string(eventType), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w, clientset, events := newTestWatch()
				w.refreshCache = func(context.Context) error {
					t.Error("a missing hint must not trigger a refresh")
					return nil
				}
				go w.watchStorageClass(t.Context())

				events.Action(eventType, newWatchTestSC(nil))
				synctest.Wait()
				assertHint(t, clientset, testHint)
				if n := countPatches(clientset); n != 1 {
					t.Fatalf("expected one patch for all pool types, got %d", n)
				}
			})
		})
	}
}

func TestHintRestoreIsRateLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, clientset, events := newTestWatch()
		go w.watchStorageClass(t.Context())

		// Another writer removes the hint every second for 10 minutes.
		for range 600 {
			stripHint(t, clientset, events)
			time.Sleep(time.Second)
		}
		if n := countPatches(clientset); n < 10 || n > 11 {
			t.Fatalf("expected about one patch per minute, got %d in 10 minutes", n)
		}

		// The last removal is not forgotten: it is restored once the interval is over.
		time.Sleep(hintRestoreInterval)
		synctest.Wait()
		assertHint(t, clientset, testHint)
	})
}

// applyIntendedState only writes the type of its own StoragePool. A hint that comes back that way
// while a restore is pending is incomplete and must not cancel the restore.
func TestPartialHintIsCompleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, clientset, events := newTestWatch()
		go w.watchStorageClass(t.Context())

		stripHint(t, clientset, events)
		assertHint(t, clientset, testHint)

		// Removed again within the interval, so the restore is delayed.
		time.Sleep(10 * time.Second)
		stripHint(t, clientset, events)
		assertHint(t, clientset, "")

		// A datastore update writes only the vSAN type before the restore is due.
		time.Sleep(10 * time.Second)
		if err := addSPTypesToSC(t.Context(), clientset, "sc1", []string{vsanDsType}); err != nil {
			t.Fatal(err)
		}
		events.Modify(newWatchTestSC(map[string]string{spTypeAnnotationKey: vsanDsType}))
		synctest.Wait()
		assertHint(t, clientset, vsanDsType)

		time.Sleep(hintRestoreInterval)
		synctest.Wait()
		assertHint(t, clientset, testHint)

		// A complete hint, in any order, needs no further writes.
		patches := countPatches(clientset)
		events.Modify(newWatchTestSC(map[string]string{
			spTypeAnnotationKey: spTypePrefix + "vsan-sna," + vsanDsType}))
		time.Sleep(time.Hour)
		synctest.Wait()
		if n := countPatches(clientset); n != patches {
			t.Fatalf("expected no patches for a complete hint, got %d", n-patches)
		}
	})
}

// A StorageClass that already has an incomplete hint when it is first seen is fixed as well.
func TestPartialHintIsCompletedOnFirstEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, clientset, events := newTestWatch()
		go w.watchStorageClass(t.Context())

		events.Add(newWatchTestSC(map[string]string{spTypeAnnotationKey: vsanDsType}))
		synctest.Wait()
		assertHint(t, clientset, testHint)
	})
}

func TestFailedHintRestoreIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, clientset, events := newTestWatch()
		failures := 1
		clientset.PrependReactor("patch", "storageclasses",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				if failures > 0 {
					failures--
					return true, nil, errors.New("api server unavailable")
				}
				return false, nil, nil
			})
		go w.watchStorageClass(t.Context())

		events.Modify(newWatchTestSC(nil))
		synctest.Wait()
		assertHint(t, clientset, "")
		time.Sleep(hintRestoreInterval)
		synctest.Wait()
		assertHint(t, clientset, testHint)
	})
}

func TestHintIsNotWrittenWithoutCompatiblePool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, clientset, events := newTestWatch()
		w.spController = &SpController{}
		go w.watchStorageClass(t.Context())

		events.Modify(newWatchTestSC(nil))
		synctest.Wait()
		if n := len(clientset.Actions()); n != 0 {
			t.Fatalf("expected no API calls, got %d", n)
		}
	})
}

func TestFailedRefreshIsRetriedWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, _, events := newTestWatch()
		w.policyToScMap = nil
		start := time.Now()
		var attempts []time.Duration
		w.refreshCache = func(context.Context) error {
			attempts = append(attempts, time.Since(start))
			// Like refreshStorageClassCache, fill the cache even if a later step fails.
			w.policyToScMap = map[string]map[string]*storagev1.StorageClass{"p1": {"sc1": newWatchTestSC(nil)}}
			if len(attempts) < 4 {
				return errors.New("vCenter unavailable")
			}
			return nil
		}
		go w.watchStorageClass(t.Context())

		events.Add(newWatchTestSC(nil))
		time.Sleep(time.Hour)
		synctest.Wait()
		// Retries after 5s, 10s and 20s, and none after the success.
		want := []time.Duration{0, 5 * time.Second, 15 * time.Second, 35 * time.Second}
		if !slices.Equal(attempts, want) {
			t.Fatalf("expected refresh attempts at %v, got %v", want, attempts)
		}
	})
}

// Reconciles that run outside of a cache refresh (host, datastore or node changes) ask for a retry.
func TestRequestedRetryRunsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, _, _ := newTestWatch()
		start := time.Now()
		var attempts []time.Duration
		w.refreshCache = func(context.Context) error {
			attempts = append(attempts, time.Since(start))
			return nil
		}
		go w.watchStorageClass(t.Context())

		// Several failures before the retry is due are covered by one retry.
		for range 3 {
			w.requestRetry()
			synctest.Wait()
			time.Sleep(time.Second)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if want := []time.Duration{5 * time.Second}; !slices.Equal(attempts, want) {
			t.Fatalf("expected refresh attempts at %v, got %v", want, attempts)
		}
	})
}

func TestFailedReconcileRequestsRetry(t *testing.T) {
	vc := simulatedVC(t, false)
	w := &StorageClassWatch{vc: vc, retryRequested: make(chan struct{}, 1)}
	spController := &SpController{vc: vc, clusterIDs: []string{"domain-c-does-not-exist"}}

	if err := ReconcileAllStoragePools(t.Context(), w, spController); err == nil {
		t.Fatal("expected an error")
	}
	if len(w.retryRequested) != 1 {
		t.Fatal("expected a retry to be requested")
	}
}

// fakeNodeAPI points the Kubernetes clients at a server that only lists an empty set of nodes.
func fakeNodeAPI(t *testing.T) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"NodeList","apiVersion":"v1","items":[]}`))
	}))
	t.Cleanup(server.Close)
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	err := os.WriteFile(kubeconfig, []byte("apiVersion: v1\nkind: Config\ncurrent-context: c\n"+
		"clusters: [{name: c, cluster: {server: \""+server.URL+"\"}}]\n"+
		"contexts: [{name: c, context: {cluster: c, user: u}}]\nusers: [{name: u, user: {}}]\n"), 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", kubeconfig)
}

// The simulator has no vSAN disk query, so it fails for every host.
func TestVsanHostQueryFailureIsReturned(t *testing.T) {
	fakeNodeAPI(t)
	vc := simulatedVC(t, false)
	if err := vc.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	finder := find.NewFinder(vc.Client.Client, false)
	dc, err := finder.DefaultDatacenter(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	finder.SetDatacenter(dc)
	clusters, err := finder.ClusterComputeResourceList(t.Context(), "*")
	if err != nil || len(clusters) == 0 {
		t.Fatalf("no cluster in the simulator: %v", err)
	}

	spController := &SpController{vc: vc, clusterIDs: []string{clusters[0].Reference().Value}}
	_, err = spController.getVsanHostCapacities(t.Context())
	if err == nil || !strings.Contains(err.Error(), "failed to query vSAN disks of host") {
		t.Fatalf("expected the host query failure to be returned, got %v", err)
	}
	err = spController.updateVsanSnaIntendedState(t.Context(), &intendedState{}, map[string]bool{},
		&StorageClassWatch{})
	if err == nil {
		t.Fatal("expected the host query failure to be returned by the SNA update")
	}
}

func TestIntendedStateListsAreSorted(t *testing.T) {
	nodesMap := map[string]bool{"n3": false, "n1": false, "n5": false, "n2": true, "n4": false}
	scMap := map[string]map[string]*storagev1.StorageClass{
		"p1": {"sc-d": nil, "sc-a": nil, "sc-c": nil},
		"p2": {"sc-b": nil, "sc-e": nil},
		"p3": {"sc-other": nil},
	}
	// Map iteration order is random, so repeat to catch a missing sort.
	for range 50 {
		if got := nodesNotInMM(nodesMap); !slices.Equal(got, []string{"n1", "n3", "n4", "n5"}) {
			t.Fatalf("unexpected nodes %v", got)
		}
		for _, policies := range [][]string{{"p1", "p2"}, {"p2", "p1"}} {
			got := storageClassesForPolicies(policies, scMap)
			if !slices.Equal(got, []string{"sc-a", "sc-b", "sc-c", "sc-d", "sc-e"}) {
				t.Fatalf("unexpected StorageClasses %v", got)
			}
		}
	}
}
