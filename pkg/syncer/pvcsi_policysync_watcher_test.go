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
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/informers"
	clientset "k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	restfake "k8s.io/client-go/rest/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	policy "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsvolumepolicysync/v1alpha1"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/prometheus"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/runtimeconfig"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

type guestWatchClient struct {
	client.WithWatch
	listed, watched atomic.Bool
	forbidden       bool
}

func (c *guestWatchClient) IsWatchListSemanticsUnSupported() bool { return true }

func (c *guestWatchClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	o := (&client.ListOptions{}).ApplyOptions(opts)
	c.listed.Store(o.Namespace == "supervisor-ns" && o.LabelSelector.String() == policy.LabelGuestCluster+"=vks")
	if c.forbidden {
		return apierrors.NewForbidden(apis.Resource(apis.CnsVolumePolicySyncItemPlural), "", errors.New("no grant"))
	}
	return c.WithWatch.List(ctx, list, opts...)
}

func (c *guestWatchClient) Watch(ctx context.Context, list client.ObjectList,
	opts ...client.ListOption) (watch.Interface, error) {
	o := (&client.ListOptions{}).ApplyOptions(opts)
	c.watched.Store(o.Namespace == "supervisor-ns" && o.LabelSelector.String() == policy.LabelGuestCluster+"=vks")
	return c.WithWatch.Watch(ctx, list, opts...)
}

func (f *guestPolicySyncFixture) sharedInformers(t *testing.T) (*k8s.InformerManager, func()) {
	ctx, cancel := context.WithCancel(t.Context())
	factory := informers.NewSharedInformerFactory(f.w.guest, 0)
	shared := k8s.NewInformerFromFactory(ctx, f.w.guest, factory)
	shared.GetPVInformer()
	shared.GetPVCInformer()
	t.Cleanup(func() { cancel(); factory.Shutdown() })
	return shared, func() { factory.Start(ctx.Done()) }
}

func (f *guestPolicySyncFixture) waitPhase(t *testing.T, phase policy.GuestSyncPhase) {
	t.Helper()
	require.Eventually(t, func() bool {
		var live policy.CnsVolumePolicySyncItem
		err := f.cns.Get(t.Context(), f.key.ObjectKey, &live)
		return err == nil && live.Status.Guest != nil && live.Status.Guest.Phase == phase
	}, 8*time.Second, 10*time.Millisecond)
}

func TestGuestPolicySyncRequiresBothFeatureGates(t *testing.T) {
	for _, gates := range [][2]bool{{false, false}, {true, false}, {false, true}} {
		ran := false
		stop := startGuestPolicySync(t.Context(), nil, gates[0], gates[1], func(context.Context) { ran = true })
		stop()
		require.False(t, ran)
	}
}

func TestGuestPolicySyncStartupReloadAndShutdown(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	shared, start := f.sharedInformers(t)
	cfg := &cnsconfig.Config{}
	cfg.GC.TanzuKubernetesClusterUID = "old-uid"
	denied := &guestWatchClient{WithWatch: f.cns, forbidden: true}
	// Simulate an older installation without the item grant.
	cfg.GC.TanzuKubernetesClusterName = "vks"
	syncer := &metadataSyncInformer{guestClient: f.guest,
		guestSupervisor: &guestSupervisor{gc: cfg.GC, core: kubefake.NewClientset(), cns: denied},
		configInfo:      cnsconfig.NewConfigurationInfo(cfg), k8sInformerManager: shared}
	sharedStop := make(chan struct{})
	probes := 0
	done := make(chan struct{})
	stop := startGuestPolicySync(t.Context(), sharedStop, true, true, func(ctx context.Context) {
		defer close(done)
		runGuestPolicySync(ctx, syncer, func(context.Context, clientset.Interface) (bool, error) {
			probes++
			switch probes {
			case 1:
				return false, errors.New("temporary discovery failure")
			case 2:
				return false, nil
			default:
				return true, nil
			}
		}, func(context.Context) (string, error) { return f.backing.Namespace, nil }, f.w.patchPVC, time.Millisecond)
	})
	defer stop()
	require.Eventually(t, denied.listed.Load, 5*time.Second, 10*time.Millisecond)
	reload := func(c client.WithWatch) {
		defer runtimeconfig.LockReload()()
		updated := &cnsconfig.Config{}
		updated.GC.TanzuKubernetesClusterName = f.w.clusterName
		updated.GC.TanzuKubernetesClusterUID = f.w.clusterUID
		syncer.replaceGuestSupervisorClients(updated, &guestSupervisor{
			namespace: f.backing.Namespace, core: f.supervisor, cns: c})
	}
	granted := &guestWatchClient{WithWatch: f.cns}
	reload(granted)
	require.Eventually(t, granted.watched.Load, 5*time.Second, 10*time.Millisecond)
	require.True(t, granted.listed.Load())
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()), "must wait for both guest caches")
	start()
	f.waitPhase(t, policy.GuestSyncPhaseApplied)
	// Reconstruct active work from the initial list after another client reload.
	restarted := &guestWatchClient{WithWatch: f.cns}
	reload(restarted)
	require.Eventually(t, restarted.watched.Load, 5*time.Second, 10*time.Millisecond)
	pvc := f.guestPVC(t)
	pvc.Status.ModifyVolumeStatus = &corev1.ModifyVolumeStatus{
		TargetVolumeAttributesClassName: policySyncTestGuestVAC, Status: corev1.PersistentVolumeClaimModifyVolumeInfeasible}
	_, err := f.guest.CoreV1().PersistentVolumeClaims(pvc.Namespace).UpdateStatus(t.Context(), pvc, metav1.UpdateOptions{})
	require.NoError(t, err)
	f.waitPhase(t, policy.GuestSyncPhaseFailed)
	close(sharedStop)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("watcher failed to join on shutdown")
	}
	require.GreaterOrEqual(t, probes, 5)
	require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
}

func guestHTTPClient(t testing.TB, respond func(*http.Request) *http.Response) clientset.Interface {
	t.Helper()
	httpClient := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		resp := respond(req)
		resp.Request = req
		return resp, nil
	})
	c, err := clientset.NewForConfigAndClient(&rest.Config{Host: "https://guest.test", QPS: -1}, httpClient)
	require.NoError(t, err)
	return c
}

func TestGuestPolicySyncDiscovery(t *testing.T) {
	for _, tc := range []struct {
		code         int
		name         string
		served, fail bool
	}{
		{200, "volumeattributesclasses", true, false},
		{200, "storageclasses", false, false},
		{404, "", false, false},
		{403, "", false, true},
	} {
		guest := guestHTTPClient(t, func(req *http.Request) *http.Response {
			require.Equal(t, "/apis/storage.k8s.io/v1", req.URL.Path)
			body := fmt.Sprintf(`{"kind":"APIResourceList","apiVersion":"v1","resources":[{"name":%q}]}`, tc.name)
			return &http.Response{StatusCode: tc.code, Header: http.Header{"Content-Type": {"application/json"}},
				Body: io.NopCloser(strings.NewReader(body))}
		})
		served, err := guestPolicySyncVACServed(t.Context(), guest)
		require.Equal(t, tc.fail, err != nil)
		require.Equal(t, tc.served, served)
	}
}

func TestGuestPolicySyncRetryMetrics(t *testing.T) {
	resource := corev1.Resource("persistentvolumeclaims")
	for _, tc := range []struct {
		err      error
		category string
	}{
		{apierrors.NewServerTimeout(resource, "patch", 1), "timeout"},
		{apierrors.NewTimeoutError("timeout", 0), "timeout"},
		{apierrors.NewForbidden(resource, "claim", errors.New("exceeded quota: class-limit, requested: 1")), "quota"},
		{apierrors.NewForbidden(resource, "claim", errors.New("access denied")), "access"},
	} {
		const operation = "patch guest PVC"
		registry := prom.NewRegistry()
		registry.MustRegister(prometheus.GuestPolicySyncRetries.WithLabelValues(operation, tc.category))
		value := func() float64 {
			metrics, err := registry.Gather()
			require.NoError(t, err)
			return metrics[0].Metric[0].Counter.GetValue()
		}
		before := value()
		recordGuestPolicySyncRetry(guestStep(operation, tc.err))
		require.Equal(t, before+1, value(), tc.err.Error())
	}
}

func TestGuestPolicySyncRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		name  string
		code  int
		body  string
		delay time.Duration
	}{
		{"plain 429", 429, "", 7 * time.Second},
		{"plain 503", 503, "", 7 * time.Second},
		{"structured 503", 503, `"reason":"ServiceUnavailable"`, 7 * time.Second},
		{"longer header", 429, `"reason":"TooManyRequests","details":{"retryAfterSeconds":2}`, 7 * time.Second},
		{"longer body", 429, `"reason":"TooManyRequests","details":{"retryAfterSeconds":9}`, 9 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newGuestPolicySyncFixture(t)
				attempts := 0
				guest := guestHTTPClient(t, func(req *http.Request) *http.Response {
					attempts++
					require.Equal(t, http.MethodPatch, req.Method)
					require.Equal(t, "/api/v1/namespaces/guest-ns/persistentvolumeclaims/guest-pvc", req.URL.Path)
					require.Equal(t, string(types.MergePatchType), req.Header.Get("Content-Type"))
					if attempts == 1 {
						f.ns.Annotations = map[string]string{common.AnnPolicySyncOptOut: "disabled"}
						_, err := f.guest.CoreV1().Namespaces().Update(t.Context(), f.ns, metav1.UpdateOptions{})
						require.NoError(t, err)
					}
					header := http.Header{"Retry-After": {"7"}}
					body := "overloaded"
					if tc.body != "" {
						header.Set("Content-Type", "application/json")
						body = fmt.Sprintf(`{"kind":"Status","apiVersion":"v1","status":"Failure","code":%d,%s}`,
							tc.code, tc.body)
					}
					return &http.Response{StatusCode: tc.code, Header: header, Body: io.NopCloser(strings.NewReader(body))}
				})
				f.w.patchPVC = guestPVCPatchOnce(guest.CoreV1().RESTClient())
				q := workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[guestItemKey](
					time.Second, time.Minute))
				defer q.ShutDown()
				f.w.queue = q
				q.Add(f.key)
				require.True(t, f.w.processNext(t.Context()))
				require.Equal(t, 1, attempts)
				require.Equal(t, 1, q.NumRequeues(f.key))
				q.Add(f.key) // A watch event before Retry-After expires.
				require.True(t, f.w.processNext(t.Context()))
				require.Equal(t, policy.GuestSyncPhasePrepared, f.live(t).Status.Guest.Phase)
				start := time.Now()
				for q.NumRequeues(f.key) > 0 {
					require.True(t, f.w.processNext(t.Context()))
				}
				require.GreaterOrEqual(t, time.Since(start), tc.delay)
				require.Equal(t, policy.ReasonGuestOptedOut, string(f.live(t).Status.Guest.Reason))
				require.Equal(t, 1, attempts)
			})
		})
	}
}

func TestGuestPolicySyncWorkerRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newGuestPolicySyncFixture(t)
		q := workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[guestItemKey](
			time.Second, time.Minute))
		defer q.ShutDown()
		f.w.queue = q
		f.w.items = deniedGuestItemReader{f.cns}
		q.Add(f.key)
		for i, d := range []time.Duration{0, time.Second, 2 * time.Second} {
			start := time.Now()
			require.True(t, f.w.processNext(t.Context()))
			require.Equal(t, d, time.Since(start))
			require.Equal(t, i+1, q.NumRequeues(f.key))
		}
		f.w.items = f.cns
		require.True(t, f.w.processNext(t.Context()))
		require.Zero(t, q.NumRequeues(f.key))
		require.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
		require.Equal(t, 1, countPolicySyncPVCPatches(f.guest.Actions()))
	})
}

func TestGuestPolicySyncWorkerShutdown(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.w.items = guestItemClient{WithWatch: f.cns, after: func(*policy.CnsVolumePolicySyncItem) error {
		cancel()
		return nil
	}}
	require.ErrorIs(t, f.w.reconcile(ctx, f.key), context.Canceled)
	require.Equal(t, policy.GuestSyncPhasePrepared, f.live(t).Status.Guest.Phase)
	require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
}

func TestGuestPolicySyncRouting(t *testing.T) {
	f := newGuestPolicySyncFixture(t)
	w := f.w
	w.clusterName = strings.Repeat("x", 64)
	_, err := w.itemInformer()
	require.Error(t, err)
	w.clusterName = f.item.Spec.GuestCluster
	informer, err := w.itemInformer()
	require.NoError(t, err)
	w.itemIndexer = informer.GetIndexer()
	require.NoError(t, w.itemIndexer.Add(f.item))
	other := f.item.DeepCopy()
	other.Spec.PVCUID = "other"
	other.Name = policy.ItemName(other.Spec.SyncUID, other.Spec.PVCUID)
	other.Spec.GuestClusterID = "another"
	require.NoError(t, w.itemIndexer.Add(other))
	w.guestPVs = corelisters.NewPersistentVolumeLister(w.pvIndexer)
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[guestItemKey]())
	defer q.ShutDown()
	w.queue = q
	for _, obj := range []any{f.pv, f.pvc, cache.DeletedFinalStateUnknown{Obj: f.pv}} {
		w.enqueueGuestVolume(obj)
		require.Equal(t, 1, q.Len())
		got, _ := q.Get()
		require.Equal(t, f.key, got)
		q.Done(got)
	}
}

func TestGuestPolicySyncWaitsForBothCaches(t *testing.T) {
	for _, pvFirst := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			f := newGuestPolicySyncFixture(t)
			shared, _ := f.sharedInformers(t)
			first, second := shared.GetPVInformer(), shared.GetPVCInformer()
			if !pvFirst {
				first, second = second, first
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			f.w.items = &guestWatchClient{WithWatch: f.cns}
			go func() { done <- f.w.run(ctx, shared) }()
			go first.RunWithContext(ctx)
			time.Sleep(time.Second)
			require.True(t, first.HasSynced())
			require.False(t, second.HasSynced())
			require.Nil(t, f.live(t).Status.Guest)
			require.Zero(t, countPolicySyncPVCPatches(f.guest.Actions()))
			go second.RunWithContext(ctx)
			time.Sleep(time.Second)
			require.Equal(t, policy.GuestSyncPhaseApplied, f.live(t).Status.Guest.Phase)
			cancel()
			require.NoError(t, <-done)
		})
	}
}

func TestGuestPolicySyncReloadInputs(t *testing.T) {
	cfg := &cnsconfig.Config{}
	cfg.GC.Endpoint = "supervisor.test"
	cfg.GC.Port = "443"
	cfg.GC.TanzuKubernetesClusterName = "vks"
	cfg.GC.TanzuKubernetesClusterUID = "cluster-id"
	s := &metadataSyncInformer{configInfo: cnsconfig.NewConfigurationInfo(cfg)}
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("initial"), 0600))
	namespace := "team"
	var nsErr error
	readNS := func(context.Context) (string, error) { return namespace, nsErr }
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: testGuestCertificate(t)})
	build := func(_ context.Context, endpoint, port string) *rest.Config {
		return &rest.Config{Host: "https://" + net.JoinHostPort(endpoint, port), BearerTokenFile: token,
			TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
	}
	reload := func(cfg *cnsconfig.Config) error {
		defer runtimeconfig.LockReload()()
		return s.configureGuestSupervisor(t.Context(), cfg, build, readNS)
	}
	// Guest startup and reload must work without a policy sync watcher.
	nsErr = errors.New("namespace unavailable")
	require.NoError(t, reload(cfg))
	_, _, _, err := newGuestPolicySyncWatcher(t.Context(), s, readNS)
	require.ErrorIs(t, err, nsErr)
	require.Nil(t, s.guestPolicySyncCancel)
	nsErr = nil
	for _, change := range []string{"token", "unreadable CA", "empty namespace", "unreadable namespace",
		"port", "namespace", "trust", "UID", "name", "endpoint"} {
		t.Run(change, func(t *testing.T) {
			before := s.configInfo.GetCfg()
			next := *before
			core, api := s.guestSupervisor.core, s.guestSupervisor.cns
			watcher, runCtx, stop, err := newGuestPolicySyncWatcher(t.Context(), s, readNS)
			require.NoError(t, err)
			defer stop()
			require.Equal(t, namespace, watcher.namespace)
			require.Equal(t, before.GC.TanzuKubernetesClusterUID, watcher.clusterUID)
			require.Equal(t, before.GC.TanzuKubernetesClusterName, watcher.clusterName)
			require.Same(t, core, watcher.supervisor)
			require.Same(t, api, watcher.items)
			switch change {
			case "token":
				require.NoError(t, os.WriteFile(token, []byte("rotated"), 0600))
			case "unreadable CA":
				old := ca
				ca = []byte("bad CA")
				defer func() { ca = old }()
			case "empty namespace":
				old := namespace
				namespace = "  "
				defer func() { namespace = old }()
			case "unreadable namespace":
				nsErr = errors.New("namespace unavailable")
				next.GC.Port = "6443"
				defer func() { nsErr = nil }()
			case "port":
				next.GC.Port = "6443"
			case "namespace":
				namespace = "other"
			case "trust":
				ca = append(ca, '\n')
			case "UID":
				next.GC.TanzuKubernetesClusterUID = "replacement"
			case "name":
				next.GC.TanzuKubernetesClusterName = "renamed"
			case "endpoint":
				next.GC.Endpoint = "replaced.test"
			}
			err = reload(&next)
			failed := change == "unreadable CA" || change == "empty namespace" || change == "unreadable namespace"
			if failed {
				require.Error(t, err)
				require.Equal(t, watcher.namespace, s.guestSupervisor.namespace)
				require.Same(t, before, s.configInfo.GetCfg())
			} else {
				require.NoError(t, err)
				require.Same(t, &next, s.configInfo.GetCfg())
			}
			if change == "token" || failed {
				require.NoError(t, runCtx.Err())
				require.Same(t, core, s.guestSupervisor.core)
				require.Same(t, api, s.guestSupervisor.cns)
			} else {
				require.ErrorIs(t, runCtx.Err(), context.Canceled)
				require.NotSame(t, core, s.guestSupervisor.core)
				require.NotSame(t, api, s.guestSupervisor.cns)
				require.Equal(t, namespace, s.guestSupervisor.namespace)
				// A retry must use the namespace published with these clients,
				// even if the mounted file changes before the next reload.
				restarted, _, cancel, err := newGuestPolicySyncWatcher(t.Context(), s,
					func(context.Context) (string, error) { return "unpublished", nil })
				require.NoError(t, err)
				defer cancel()
				require.Equal(t, namespace, restarted.namespace)
				require.Same(t, s.guestSupervisor.core, restarted.supervisor)
				require.Same(t, s.guestSupervisor.cns, restarted.items)
				require.Equal(t, net.JoinHostPort(next.GC.Endpoint, next.GC.Port),
					s.guestSupervisor.core.CoreV1().RESTClient().Get().URL().Host)
			}
		})
	}
}

func TestGuestPolicySyncSharedClientCARotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ca.crt")
	first := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: testGuestCertificate(t)})
	second, _, err := cert.GenerateSelfSignedCertKey("supervisor.test", nil, nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, first, 0600))
	synctest.Test(t, func(t *testing.T) {
		cfg := &cnsconfig.Config{}
		s := &metadataSyncInformer{configInfo: cnsconfig.NewConfigurationInfo(cfg)}
		build := func(context.Context, string, string) *rest.Config {
			return &rest.Config{Host: "https://supervisor.test", TLSClientConfig: rest.TLSClientConfig{CAFile: path}}
		}
		readNS := func(context.Context) (string, error) { return "team", nil }
		require.NoError(t, s.configureGuestSupervisor(t.Context(), cfg, build, readNS))
		// Health and resize keep the original shared client across reloads.
		informer := s.guestSupervisor.core
		checkTrust := func(c clientset.Interface, want []byte) {
			t.Helper()
			rt := c.CoreV1().RESTClient().(*rest.RESTClient).Client.Transport
			// Trigger the transport's CA refresh check without opening a connection.
			req, err := http.NewRequest(http.MethodGet, "https:///missing-host", nil)
			require.NoError(t, err)
			_, err = rt.RoundTrip(req)
			require.Error(t, err)
			tls, err := utilnet.TLSClientConfig(rt)
			require.NoError(t, err)
			roots := x509.NewCertPool()
			require.True(t, roots.AppendCertsFromPEM(want))
			require.True(t, roots.Equal(tls.RootCAs))
		}
		checkTrust(informer, first)
		require.NoError(t, os.WriteFile(path, second, 0600))
		time.Sleep(10 * time.Minute)
		checkTrust(informer, second)
		require.NoError(t, s.configureGuestSupervisor(t.Context(), cfg, build, readNS))
		checkTrust(s.guestSupervisor.core, second)
	})
}

func testGuestCertificate(t *testing.T) []byte {
	t.Helper()
	s := httptest.NewTLSServer(http.NotFoundHandler())
	defer s.Close()
	return s.Certificate().Raw
}
