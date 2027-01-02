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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
)

func TestGuestPolicySyncListLeaderCancellation(t *testing.T) {
	for _, duringList := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			var lists guestPolicySyncLists[bool]
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			list := func(ctx context.Context, keys sets.Set[string]) (map[string]bool, error) {
				if keys.Has("leader") {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return map[string]bool{"follower": true}, nil
			}
			results := make(chan error, 2)
			go func() { _, err := lists.read(ctx, "leader", list); results <- err }()
			synctest.Wait()
			go func() {
				found, err := lists.read(t.Context(), "follower", list)
				assert.True(t, found)
				results <- err
			}()
			synctest.Wait()
			if duringList {
				time.Sleep(2 * guestPolicySyncListBatchDelay)
			}
			cancel()
			require.ErrorIs(t, <-results, context.Canceled)
			require.NoError(t, <-results)
		})
	}
}

// Exercise the two live inventory rounds for a new request. Serve pre-encoded
// pages through client-go so the measurement includes decoding and filtering,
// without network latency or fake clientset deep copies of the whole inventory.
func BenchmarkGuestPolicySyncInventory(b *testing.B) {
	const pageSize = 500
	pages := make(map[string][][]byte)
	for resource, total := range map[string]int{"persistentvolumes": 10000, "volumeattachments": 5000,
		"volumeattributesclasses": 100} {
		for offset := 0; offset < total; offset += pageSize {
			end := min(total, offset+pageSize)
			page := struct {
				Metadata metav1.ListMeta `json:"metadata"`
				Items    []any           `json:"items"`
			}{}
			if end < total {
				page.Metadata.Continue = strconv.Itoa(end)
			}
			for i := offset; i < end; i++ {
				name := fmt.Sprintf("volume-%d", i)
				meta := metav1.ObjectMeta{Name: name}
				var obj any
				switch resource {
				case "persistentvolumes":
					pv := corev1.PersistentVolume{ObjectMeta: meta}
					pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: common.VSphereCSIDriverName, VolumeHandle: name}
					obj = pv
				case "volumeattachments":
					va := storagev1.VolumeAttachment{ObjectMeta: meta}
					va.Spec.Source.PersistentVolumeName = ptr.To(name)
					obj = va
				case "volumeattributesclasses":
					obj = testPolicySyncVAC(name, name)
				}
				page.Items = append(page.Items, obj)
			}
			data, err := json.Marshal(page)
			require.NoError(b, err)
			pages[resource] = append(pages[resource], data)
		}
	}
	for _, workers := range []int{1, guestPolicySyncWorkers} {
		b.Run(fmt.Sprintf("%d requests per batch", workers), func(b *testing.B) {
			handles := sets.New[string]()
			for i := range workers {
				handles.Insert(fmt.Sprintf("volume-%d", 9999-i))
			}
			calls := 0
			w := guestPolicySyncWatcher{guest: guestHTTPClient(b, func(r *http.Request) *http.Response {
				calls++
				offset, _ := strconv.Atoi(r.URL.Query().Get("continue"))
				data := pages[path.Base(r.URL.Path)][offset/pageSize]
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
					Body: io.NopCloser(bytes.NewReader(data))}
			})}
			for b.Loop() {
				for range 2 {
					pvs, err := w.listGuestPVs(b.Context(), handles)
					require.NoError(b, err)
					require.Len(b, pvs, workers)
					_, err = w.listGuestAttachments(b.Context(), handles)
					require.NoError(b, err)
					_, err = w.listGuestVACs(b.Context(), sets.New("volume-0"))
					require.NoError(b, err)
				}
			}
			b.ReportMetric(float64(calls)/float64(b.N*workers), "pages/request")
		})
	}
}

func TestGuestPolicySyncSlowInventory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		lists := 0
		f.guest.PrependReactor("list", "persistentvolumes", func(clienttesting.Action) (bool, runtime.Object, error) {
			lists++
			time.Sleep(guestPolicySyncDeadline * 2 / 3)
			return false, nil, nil
		})
		start := time.Now()
		require.NoError(t, f.w.reconcile(t.Context(), f.key))
		require.Greater(t, time.Since(start), guestPolicySyncDeadline)
		require.Equal(t, 2, lists)
		require.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
		require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	})
}
