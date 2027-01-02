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

package syncer

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo"
)

var testCVIResource = schema.GroupVersionResource{Group: "cns.vmware.com", Version: "v1alpha1",
	Resource: "cnsvolumeinfoes"}

// The reconciler is driven only by API events here: a real informer with the production indexers, its
// event handlers, the queue and the workers.
func TestSPUSharedCapacityFollowsAPIEvents(t *testing.T) {
	setLinkedCloneSharedQuota(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("0"))
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{testCVIResource: "CNSVolumeInfoList"})
	informer := dynamicinformer.NewFilteredDynamicInformer(dyn, testCVIResource, "vmware-system-csi", 0,
		cnsvolumeinfo.SPUSnapshotIndexers(), nil).Informer()
	r, err := newSPUSnapshotReconciler(e.client, informer, e.queue, nil)
	require.NoError(t, err)
	go informer.Run(ctx.Done())
	done := make(chan struct{})
	go func() { r.run(ctx, 2); close(done) }()

	cvis := dyn.Resource(testCVIResource).Namespace("vmware-system-csi")
	usedBecomes := func(want int64, step string) {
		t.Helper()
		require.Eventually(t, func() bool {
			return e.spu(t).Status.ResourceTypeLevelQuotaUsage.Used.Value() == want
		}, 10*time.Second, 5*time.Millisecond, step)
	}
	patch := func(name, body string) {
		t.Helper()
		_, err := cvis.Patch(ctx, name, types.MergePatchType, []byte(body), metav1.PatchOptions{})
		require.NoError(t, err)
	}

	_, err = cvis.Create(ctx, testCVI("clone", "gold", "", testPolicyID, "", false, ""), metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = cvis.Create(ctx, linkedCloneCVI("sibling", "4Mi"), metav1.CreateOptions{})
	require.NoError(t, err)
	usedBecomes(4*testMi, "sibling created with a shared capacity")

	patch("clone", `{"spec":{"sharedcapacity":"6Mi"}}`)
	usedBecomes(10*testMi, "first shared capacity on an existing volume, not indexed until now")

	patch("clone", `{"spec":{"aggregatedsnapshotsize":"100Mi","validaggregatedsnapshotsize":true}}`)
	usedBecomes(110*testMi, "clone takes a snapshot")

	patch("clone", `{"spec":{"sharedcapacity":"0"}}`)
	usedBecomes(104*testMi, "clone stops sharing")

	patch("clone", `{"spec":{"sharedcapacity":"2Mi"}}`)
	usedBecomes(106*testMi, "clone shares again")

	patch("clone", `{"spec":{"storagePolicyID":"other-policy"}}`)
	usedBecomes(4*testMi, "clone moves to another policy")

	patch("clone", `{"spec":{"storagePolicyID":"`+testPolicyID+`"}}`)
	usedBecomes(106*testMi, "clone moves back")

	patch("clone", `{"spec":{"sharedcapacity":null}}`)
	usedBecomes(104*testMi, "shared capacity removed, snapshot stays")

	require.NoError(t, cvis.Delete(ctx, "sibling", metav1.DeleteOptions{}))
	usedBecomes(100*testMi, "sibling deleted")

	require.NoError(t, cvis.Delete(ctx, "clone", metav1.DeleteOptions{}))
	usedBecomes(0, "all volumes deleted")

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("workers did not stop on cancellation")
	}
}

// randomCVI returns a CnsVolumeInfo and what it should add to the snapshot usage of testSPU, worked out
// independently of the code under test.
func randomCVI(r *rand.Rand, name string, sharedEnabled bool) (cvi *unstructured.Unstructured, want int64,
	missing bool) {
	sc, policy := "gold", testPolicyID
	if r.Intn(5) == 0 {
		sc = "silver"
	}
	if r.Intn(5) == 0 {
		policy = "other-policy"
	}
	counted := sc == "gold" && policy == testPolicyID

	size, valid := "", r.Intn(3) != 0
	var sizeMi int64
	if r.Intn(2) == 0 {
		sizeMi = r.Int63n(1 << 20)
		size = fmt.Sprintf("%dMi", sizeMi)
	} else if r.Intn(3) != 0 {
		valid = false // A volume which never had a snapshot.
	}
	snapTime := ""
	if size == "" && valid {
		snapTime = "2026-01-01T00:00:00Z" // Marked valid with no size: only the time makes it count.
		valid = false
	}
	cvi = testCVI(name, sc, "", policy, size, valid, snapTime)
	if counted {
		want += sizeMi * testMi // An invalid size is counted at its last known value.
		missing = !valid && (size != "" || snapTime != "")
	}

	if r.Intn(2) == 0 {
		sharedMi := r.Int63n(1 << 20)
		switch r.Intn(3) {
		case 0:
			withShared(cvi, fmt.Sprintf("%dMi", sharedMi))
		case 1:
			withShared(cvi, sharedMi*testMi)
		default:
			withShared(cvi, fmt.Sprintf("%d", sharedMi*testMi))
		}
		if counted && sharedEnabled {
			want += sharedMi * testMi
		}
	}
	return cvi, want, missing
}

// Random inventories, changed at random, always add up to the sum worked out by randomCVI.
func TestSPUSharedCapacityRandomInventories(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		for seed := int64(1); seed <= 25; seed++ {
			t.Run(fmt.Sprintf("enabled=%v/seed=%d", enabled, seed), func(t *testing.T) {
				setLinkedCloneSharedQuota(t, enabled)
				r := rand.New(rand.NewSource(seed))
				e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("0"))
				type entry struct {
					cvi     *unstructured.Unstructured
					want    int64
					missing bool
				}
				live := map[string]entry{}
				indexer := e.informer.GetIndexer()
				for step := 0; step < 40; step++ {
					name := fmt.Sprintf("vol-%d", r.Intn(12))
					old, exists := live[name]
					if exists && r.Intn(4) == 0 {
						require.NoError(t, indexer.Delete(old.cvi))
						delete(live, name)
					} else {
						cvi, want, missing := randomCVI(r, name, enabled)
						require.NoError(t, indexer.Update(cvi))
						live[name] = entry{cvi, want, missing}
					}

					var want int64
					missing := false
					for _, v := range live {
						want += v.want
						missing = missing || v.missing
					}
					require.Equal(t, want, reconciledUsed(t, e), "step %d", step)
					_, annotated := e.spu(t).Annotations[common.MissingSnapshotAggregatedCapacity]
					require.Equal(t, missing, annotated, "step %d", step)
				}
			})
		}
	}
}

// Volumes change while the workers recompute. Run with -race. Used must settle on the final sum.
func TestSPUSharedCapacityConcurrentChanges(t *testing.T) {
	setLinkedCloneSharedQuota(t, true)
	ctx := context.Background()
	e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("0"))
	indexer := e.informer.GetIndexer()

	var writers sync.WaitGroup
	stop := make(chan struct{})
	reconciled := make(chan struct{})
	go func() {
		defer close(reconciled)
		for {
			select {
			case <-stop:
				return
			default:
				assert.NoError(t, e.r.reconcile(ctx, testSPUKey))
			}
		}
	}()
	const volumes, changes = 8, 50
	for v := 0; v < volumes; v++ {
		writers.Add(1)
		go func(name string) {
			defer writers.Done()
			for i := 1; i <= changes; i++ {
				assert.NoError(t, indexer.Update(linkedCloneCVI(name, fmt.Sprintf("%dMi", i))))
			}
		}(fmt.Sprintf("clone-%d", v))
	}
	writers.Wait()
	close(stop)
	<-reconciled

	assert.Equal(t, int64(volumes*changes)*testMi, reconciledUsed(t, e))
}

func TestSPUSharedCapacityEdgeValues(t *testing.T) {
	tests := []struct {
		name    string
		value   interface{}
		want    int64
		wantErr bool
	}{
		{name: "binary suffix", value: "1Gi", want: 1 << 30},
		{name: "decimal suffix", value: "1G", want: 1000000000},
		{name: "plain bytes string", value: "1048577", want: 1048577},
		{name: "int64", value: int64(5), want: 5},
		{name: "integral float", value: float64(7), want: 7},
		{name: "null", value: nil, want: 0},
		{name: "one TiB", value: "1Ti", want: 1 << 40},
		{name: "fractional float", value: 1.5, wantErr: true},
		{name: "float out of range", value: 1e30, wantErr: true},
		{name: "empty string", value: "", wantErr: true},
		{name: "space", value: " ", wantErr: true},
		{name: "negative integer", value: int64(-1), wantErr: true},
		{name: "object", value: map[string]interface{}{"a": "b"}, wantErr: true},
		{name: "list", value: []interface{}{"1Mi"}, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			setLinkedCloneSharedQuota(t, true)
			cvi := withShared(testCVI("clone", "gold", "", testPolicyID, "", false, ""), test.value)

			total, missing, err := sumSnapshotCapacity([]interface{}{cvi}, testPolicyID)

			assert.False(t, missing)
			if test.wantErr {
				assert.ErrorContains(t, err, `"clone" has invalid shared capacity`)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, total.Value())
			// The value survives the JSON round trip which the API server applies.
			raw, err := json.Marshal(cvi.Object)
			require.NoError(t, err)
			decoded := &unstructured.Unstructured{}
			require.NoError(t, decoded.UnmarshalJSON(raw))
			total, _, err = sumSnapshotCapacity([]interface{}{decoded}, testPolicyID)
			require.NoError(t, err)
			assert.Equal(t, test.want, total.Value())
		})
	}
}

// With the feature disabled a malformed shared capacity must not hold back the snapshot usage.
func TestSPUSharedCapacityMalformedIgnoredWhenDisabled(t *testing.T) {
	setLinkedCloneSharedQuota(t, false)
	e := newSPUTestEnv(t, interceptor.Funcs{}, testSPU("0"))
	e.put(t, withShared(testCVI("a", "gold", "", testPolicyID, "10Mi", true, ""), "lots"),
		withShared(testCVI("b", "gold", "", testPolicyID, "", false, ""), true))

	assert.Equal(t, 10*testMi, reconciledUsed(t, e))
}
