/*
Copyright 2024 The Kubernetes Authors.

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

package kubernetes

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	restclient "k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/retry"
)

func setupFlags() {
	flag.String("kubeconfig", "", "Path to the kubeconfig file")
}

func TestGetKubeConfigPath(t *testing.T) {
	// Helper function to reset flags after each test
	resetFlags := func() {
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
		setupFlags()
	}

	// Test case: Environment variable set, flag not set
	t.Run("EnvVarSetFlagNotSet", func(t *testing.T) {
		resetFlags()
		ctx := context.Background()
		expectedPath := "/path/from/env"
		os.Setenv(clientcmd.RecommendedConfigPathEnvVar, expectedPath)
		defer os.Unsetenv(clientcmd.RecommendedConfigPathEnvVar)

		result := getKubeConfigPath(ctx)
		assert.Equal(t, expectedPath, result)
	})

	// Test case: Environment variable not set, flag set
	t.Run("EnvVarNotSetFlagSet", func(t *testing.T) {
		resetFlags()
		ctx := context.Background()
		expectedPath := "/path/from/flag"
		err := flag.Set("kubeconfig", expectedPath)
		assert.Nil(t, err, nil)
		result := getKubeConfigPath(ctx)
		assert.Equal(t, expectedPath, result)
	})

	// Test case: Both environment variable and flag set, flag should take precedence
	t.Run("EnvVarSetFlagSet", func(t *testing.T) {
		resetFlags()
		ctx := context.Background()
		envPath := "/path/from/env"
		flagPath := "/path/from/flag"
		err := os.Setenv(clientcmd.RecommendedConfigPathEnvVar, envPath)
		assert.Nil(t, err, nil)
		defer os.Unsetenv(clientcmd.RecommendedConfigPathEnvVar)
		err = flag.Set("kubeconfig", flagPath)
		assert.Nil(t, err, nil)

		result := getKubeConfigPath(ctx)
		assert.Equal(t, flagPath, result)
	})

	// Test case: Neither environment variable nor flag set
	t.Run("NeitherEnvVarNorFlagSet", func(t *testing.T) {
		resetFlags()
		ctx := context.Background()

		result := getKubeConfigPath(ctx)
		assert.Equal(t, "", result)
	})

	// Test case: Environment variable set, flag set but empty
	t.Run("EnvVarSetFlagEmpty", func(t *testing.T) {
		resetFlags()
		ctx := context.Background()
		expectedPath := "/path/from/env"
		os.Setenv(clientcmd.RecommendedConfigPathEnvVar, expectedPath)
		defer os.Unsetenv(clientcmd.RecommendedConfigPathEnvVar)
		err := flag.Set("kubeconfig", "")
		assert.Nil(t, err, nil)

		result := getKubeConfigPath(ctx)
		assert.Equal(t, expectedPath, result)
	})
}

const (
	testGroup    = "vmware.infrastructure.cluster.x-k8s.io"
	testResource = "vsphereclusters"
)

// mockDiscovery allows tests to control exactly what ServerGroupsAndResources returns.
type mockDiscovery struct {
	discovery.DiscoveryInterface
	groups []*metav1.APIGroup
	lists  []*metav1.APIResourceList
	err    error
}

func (m *mockDiscovery) ServerGroupsAndResources() ([]*metav1.APIGroup, []*metav1.APIResourceList, error) {
	return m.groups, m.lists, m.err
}

func apiGroup(name, preferredVersion string) *metav1.APIGroup {
	return &metav1.APIGroup{
		Name: name,
		PreferredVersion: metav1.GroupVersionForDiscovery{
			Version: preferredVersion,
		},
	}
}

func apiResourceList(groupVersion string, resources ...string) *metav1.APIResourceList {
	list := &metav1.APIResourceList{GroupVersion: groupVersion}
	for _, r := range resources {
		list.APIResources = append(list.APIResources, metav1.APIResource{Name: r})
	}
	return list
}

func TestGetPreferredVersionFromDiscovery_PreferredVersionInGroups(t *testing.T) {
	dc := &mockDiscovery{
		groups: []*metav1.APIGroup{
			apiGroup(testGroup, "v1beta2"),
		},
		lists: []*metav1.APIResourceList{
			apiResourceList(testGroup+"/v1beta2", testResource),
		},
	}

	got, err := getPreferredVersionFromDiscovery(context.Background(), dc, testGroup, testResource)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "v1beta2" {
		t.Errorf("expected v1beta2, got %q", got)
	}
}

func TestGetPreferredVersionFromDiscovery_FallbackToResourceList(t *testing.T) {
	// Group has no PreferredVersion set — should fall through to resource list scan.
	dc := &mockDiscovery{
		groups: []*metav1.APIGroup{
			{Name: testGroup, PreferredVersion: metav1.GroupVersionForDiscovery{Version: ""}},
		},
		lists: []*metav1.APIResourceList{
			apiResourceList(testGroup+"/v1beta3", testResource),
		},
	}

	got, err := getPreferredVersionFromDiscovery(context.Background(), dc, testGroup, testResource)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "v1beta3" {
		t.Errorf("expected v1beta3, got %q", got)
	}
}

func TestGetPreferredVersionFromDiscovery_GroupNotInGroupsList_FoundInResourceList(t *testing.T) {
	// Target group absent from groups slice entirely — fallback list scan must find it.
	dc := &mockDiscovery{
		groups: []*metav1.APIGroup{
			apiGroup("some.other.group", "v1"),
		},
		lists: []*metav1.APIResourceList{
			apiResourceList(testGroup+"/v1alpha1", testResource),
		},
	}

	got, err := getPreferredVersionFromDiscovery(context.Background(), dc, testGroup, testResource)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "v1alpha1" {
		t.Errorf("expected v1alpha1, got %q", got)
	}
}

func TestGetPreferredVersionFromDiscovery_TotalFailure_NilLists(t *testing.T) {
	dc := &mockDiscovery{
		groups: nil,
		lists:  nil,
		err:    errors.New("api server unreachable"),
	}

	got, err := getPreferredVersionFromDiscovery(context.Background(), dc, testGroup, testResource)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if got != "" {
		t.Errorf("expected empty string on error, got %q", got)
	}
}

func TestGetPreferredVersionFromDiscovery_PartialFailure_TargetGroupUnavailable(t *testing.T) {
	// ErrGroupDiscoveryFailed with the target group in the failed set.
	// lists is non-nil but does not contain the target group.
	partialErr := &discovery.ErrGroupDiscoveryFailed{
		Groups: map[schema.GroupVersion]error{
			{Group: testGroup, Version: "v1beta2"}: errors.New("timeout"),
		},
	}
	dc := &mockDiscovery{
		groups: []*metav1.APIGroup{
			apiGroup("some.other.group", "v1"),
		},
		lists: []*metav1.APIResourceList{
			apiResourceList("some.other.group/v1", "otherobjects"),
		},
		err: partialErr,
	}

	got, err := getPreferredVersionFromDiscovery(context.Background(), dc, testGroup, testResource)
	if err == nil {
		t.Fatal("expected error when target group is missing from partial discovery, got nil")
	}
	if got != "" {
		t.Errorf("expected empty string on error, got %q", got)
	}
}

func TestGetPreferredVersionFromDiscovery_PartialFailure_TargetGroupStillAvailable(t *testing.T) {
	// ErrGroupDiscoveryFailed for an unrelated group — target group is still in lists.
	partialErr := &discovery.ErrGroupDiscoveryFailed{
		Groups: map[schema.GroupVersion]error{
			{Group: "unrelated.group", Version: "v1"}: errors.New("timeout"),
		},
	}
	dc := &mockDiscovery{
		groups: []*metav1.APIGroup{
			apiGroup(testGroup, "v1beta2"),
		},
		lists: []*metav1.APIResourceList{
			apiResourceList(testGroup+"/v1beta2", testResource),
		},
		err: partialErr,
	}

	got, err := getPreferredVersionFromDiscovery(context.Background(), dc, testGroup, testResource)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "v1beta2" {
		t.Errorf("expected v1beta2 when target group is available despite partial error, got %q", got)
	}
}

func TestGetPreferredVersionFromDiscovery_GroupAndResourceNotFound(t *testing.T) {
	dc := &mockDiscovery{
		groups: []*metav1.APIGroup{
			apiGroup("some.other.group", "v1"),
		},
		lists: []*metav1.APIResourceList{
			apiResourceList("some.other.group/v1", "otherobjects"),
		},
	}

	got, err := getPreferredVersionFromDiscovery(context.Background(), dc, testGroup, testResource)
	if err == nil {
		t.Fatal("expected error when group not found, got nil")
	}
	if got != "" {
		t.Errorf("expected empty string on error, got %q", got)
	}
}

func TestGetPreferredVersionFromDiscovery_ResourceNotInMatchingGroup(t *testing.T) {
	// Group is found but does not serve the requested resource.
	dc := &mockDiscovery{
		groups: []*metav1.APIGroup{
			{Name: testGroup, PreferredVersion: metav1.GroupVersionForDiscovery{Version: ""}},
		},
		lists: []*metav1.APIResourceList{
			apiResourceList(testGroup+"/v1beta2", "otherobjects"),
		},
	}

	got, err := getPreferredVersionFromDiscovery(context.Background(), dc, testGroup, testResource)
	if err == nil {
		t.Fatal("expected error when resource not in group, got nil")
	}
	if got != "" {
		t.Errorf("expected empty string on error, got %q", got)
	}
}

func TestGetRestClientConfigForSupervisor(t *testing.T) {
	ctx := context.Background()
	var gotAuth string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	caFile := filepath.Join(dir, "ca.crt")
	assert.NoError(t, os.WriteFile(tokenFile, []byte("token-v1"), 0600))
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	assert.NoError(t, os.WriteFile(caFile, caPEM, 0600))

	u, err := url.Parse(srv.URL)
	assert.NoError(t, err)

	cfg := getRestClientConfigForSupervisor(ctx, u.Hostname(), u.Port(), tokenFile, caFile)
	assert.NotNil(t, cfg)
	// The token file must be set so that client-go re-reads rotated tokens.
	assert.Equal(t, tokenFile, cfg.BearerTokenFile)
	assert.Equal(t, "token-v1", cfg.BearerToken)

	rt, err := restclient.TransportFor(cfg)
	assert.NoError(t, err)
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	assert.NoError(t, err)
	resp, err := rt.RoundTrip(req)
	assert.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, "Bearer token-v1", gotAuth)

	t.Run("MissingTokenFile", func(t *testing.T) {
		assert.Nil(t, getRestClientConfigForSupervisor(ctx, "h", "1", filepath.Join(dir, "none"), caFile))
	})
	t.Run("InvalidCA", func(t *testing.T) {
		assert.Nil(t, getRestClientConfigForSupervisor(ctx, "h", "1", tokenFile, filepath.Join(dir, "none")))
	})
}

func TestAddFinalizerOnPVC(t *testing.T) {
	ctx := context.Background()
	ns, name, finalizer, other :=
		"mock-namespace", "mock-pvc", "cns.vmware.com/unregister-protection", "example.com/other"

	t.Run("WhenPVCNameIsEmpty", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset()

		err := AddFinalizerOnPVC(ctx, c, "", ns, finalizer)

		assert.Error(t, err)
		assert.Empty(t, c.Actions(), "Expected no API calls")
	})

	t.Run("WhenCreatingPatchFails", func(t *testing.T) {
		t.Skip("unreachable: json.Marshal cannot fail for a map of strings")
	})

	t.Run("WhenPatchingPVCFails", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset(&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Finalizers: []string{}},
		})
		c.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("internal server error")
			})

		err := AddFinalizerOnPVC(ctx, c, name, ns, finalizer)

		assert.EqualError(t, err, "internal server error")
	})

	t.Run("WhenPVCIsBeingDeletedAndPatchIsForbidden", func(t *testing.T) {
		now := metav1.Now()
		c := k8sfake.NewSimpleClientset(&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, DeletionTimestamp: &now},
		})
		c.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewForbidden(
					schema.GroupResource{Resource: "persistentvolumeclaims"}, name, errors.New("no new finalizers"))
			})

		assert.NoError(t, AddFinalizerOnPVC(ctx, c, name, ns, finalizer))
	})

	t.Run("WhenPatchIsForbiddenForAnotherReason", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset(&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		})
		c.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewForbidden(
					schema.GroupResource{Resource: "persistentvolumeclaims"}, name, errors.New("rbac"))
			})

		assert.True(t, apierrors.IsForbidden(AddFinalizerOnPVC(ctx, c, name, ns, finalizer)))
	})

	t.Run("WhenSuccessful", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset(&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Finalizers: []string{other}},
		})

		err := AddFinalizerOnPVC(ctx, c, name, ns, finalizer)

		assert.NoError(t, err)
		pvc, err := c.CoreV1().PersistentVolumeClaims(ns).Get(ctx, name, metav1.GetOptions{})
		assert.NoError(t, err)
		assert.ElementsMatch(t, []string{other, finalizer}, pvc.Finalizers)
		patch, ok := c.Actions()[0].(k8stesting.PatchAction)
		assert.True(t, ok, "Expected a patch, not an update")
		assert.Equal(t, apitypes.StrategicMergePatchType, patch.GetPatchType())
	})
}

func TestRemoveFinalizerFromPVC(t *testing.T) {
	ctx := context.Background()
	ns, name, finalizer, other := "mock-namespace", "mock-pvc", "cns.vmware.com/unregister-protection", "example.com/other"

	t.Run("WhenPVCNameIsEmpty", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset()

		err := RemoveFinalizerFromPVC(ctx, c, "", ns, finalizer)

		assert.Error(t, err)
		assert.Empty(t, c.Actions(), "Expected no API calls")
	})

	t.Run("WhenCreatingPatchFails", func(t *testing.T) {
		t.Skip("unreachable: json.Marshal cannot fail for a map of strings")
	})

	t.Run("WhenPatchingPVCFails", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset(&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Finalizers: []string{finalizer}},
		})
		c.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("internal server error")
			})

		err := RemoveFinalizerFromPVC(ctx, c, name, ns, finalizer)

		assert.EqualError(t, err, "internal server error")
	})

	t.Run("WhenSuccessful", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset(&v1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Finalizers: []string{other, finalizer}},
		})

		err := RemoveFinalizerFromPVC(ctx, c, name, ns, finalizer)

		assert.NoError(t, err)
		pvc, err := c.CoreV1().PersistentVolumeClaims(ns).Get(ctx, name, metav1.GetOptions{})
		assert.NoError(t, err)
		assert.Equal(t, []string{other}, pvc.Finalizers)
		patch, ok := c.Actions()[0].(k8stesting.PatchAction)
		assert.True(t, ok, "Expected a patch, not an update")
		assert.Equal(t, apitypes.StrategicMergePatchType, patch.GetPatchType())
	})
}

func TestRetainPersistentVolume(t *testing.T) {
	ctx := context.Background()
	name := "mock-pv"

	t.Run("WhenPVNameIsEmpty", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset()

		assert.Error(t, RetainPersistentVolume(ctx, c, ""))
		assert.Empty(t, c.Actions(), "Expected no API calls")
	})

	t.Run("WhenPatchingPVFails", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset(&v1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: name}})
		c.PrependReactor("patch", "persistentvolumes",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("internal server error")
			})

		assert.EqualError(t, RetainPersistentVolume(ctx, c, name), "internal server error")
	})

	t.Run("WhenSuccessful", func(t *testing.T) {
		c := k8sfake.NewSimpleClientset(&v1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       v1.PersistentVolumeSpec{PersistentVolumeReclaimPolicy: v1.PersistentVolumeReclaimDelete},
		})

		assert.NoError(t, RetainPersistentVolume(ctx, c, name))

		pv, err := c.CoreV1().PersistentVolumes().Get(ctx, name, metav1.GetOptions{})
		assert.NoError(t, err)
		assert.Equal(t, v1.PersistentVolumeReclaimRetain, pv.Spec.PersistentVolumeReclaimPolicy)
		patch, ok := c.Actions()[0].(k8stesting.PatchAction)
		assert.True(t, ok, "Expected a patch, not an update")
		assert.Equal(t, apitypes.MergePatchType, patch.GetPatchType())
	})
}

func newTestPVC(annotations map[string]string) *v1.PersistentVolumeClaim {
	return &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-1", Namespace: "ns1", Annotations: annotations, ResourceVersion: "1",
		},
	}
}

// capturePVCPatches records the body of every PVC patch request.
func capturePVCPatches(client *k8sfake.Clientset) *[]map[string]interface{} {
	var bodies []map[string]interface{}
	client.PrependReactor("patch", "persistentvolumeclaims",
		func(action k8stesting.Action) (bool, runtime.Object, error) {
			var body map[string]interface{}
			if err := json.Unmarshal(action.(k8stesting.PatchAction).GetPatch(), &body); err != nil {
				return true, nil, err
			}
			bodies = append(bodies, body)
			return false, nil, nil
		})
	return &bodies
}

func TestPatchPVCAnnotations(t *testing.T) {
	ctx := context.TODO()

	t.Run("patch carries only the targeted keys", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(map[string]string{"a": "1", "b": "2"}))
		bodies := capturePVCPatches(client)
		err := PatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			PVCAnnotationPatch{Set: map[string]string{"c": "3"}, Remove: []string{"a"}})
		assert.NoError(t, err)
		assert.Len(t, *bodies, 1)
		meta := (*bodies)[0]["metadata"].(map[string]interface{})
		assert.Equal(t, map[string]interface{}{"c": "3", "a": nil}, meta["annotations"])
		assert.NotContains(t, meta, "resourceVersion")
		got, _ := client.CoreV1().PersistentVolumeClaims("ns1").Get(ctx, "pvc-1", metav1.GetOptions{})
		assert.Equal(t, map[string]string{"b": "2", "c": "3"}, got.Annotations)
	})

	t.Run("key removed by another writer is not restored", func(t *testing.T) {
		// The caller's cached copy would have had "marker"; the server no longer does.
		client := k8sfake.NewClientset(newTestPVC(map[string]string{"keep": "1"}))
		err := PatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			PVCAnnotationPatch{Set: map[string]string{"new": "x"}})
		assert.NoError(t, err)
		got, _ := client.CoreV1().PersistentVolumeClaims("ns1").Get(ctx, "pvc-1", metav1.GetOptions{})
		assert.NotContains(t, got.Annotations, "marker")
		assert.Equal(t, map[string]string{"keep": "1", "new": "x"}, got.Annotations)
	})

	t.Run("removing a missing key succeeds", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(nil))
		assert.NoError(t, PatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			PVCAnnotationPatch{Remove: []string{"absent"}}))
	})

	t.Run("key in both set and remove is rejected without an API call", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(nil))
		bodies := capturePVCPatches(client)
		err := PatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			PVCAnnotationPatch{Set: map[string]string{"a": "1"}, Remove: []string{"a"}})
		assert.Error(t, err)
		assert.Empty(t, *bodies)
	})

	t.Run("empty patch makes no API call", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(nil))
		bodies := capturePVCPatches(client)
		assert.NoError(t, PatchPVCAnnotations(ctx, client, "ns1", "pvc-1", PVCAnnotationPatch{}))
		assert.Empty(t, *bodies)
	})
}

func TestConditionallyPatchPVCAnnotations(t *testing.T) {
	ctx := context.TODO()
	setA := PVCAnnotationPatch{Set: map[string]string{"a": "1"}}
	conflict := func() error {
		return apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, "pvc-1",
			errors.New("the object has been modified"))
	}

	t.Run("patch carries the resourceVersion that was read", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(nil))
		bodies := capturePVCPatches(client)
		_, err := ConditionallyPatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			func(context.Context, *v1.PersistentVolumeClaim) (PVCAnnotationPatch, error) { return setA, nil })
		assert.NoError(t, err)
		meta := (*bodies)[0]["metadata"].(map[string]interface{})
		assert.Equal(t, "1", meta["resourceVersion"])
	})

	t.Run("409 re-reads, re-runs the check and succeeds", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(map[string]string{"marker": ""}))
		patches := 0
		client.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				patches++
				if patches > 1 {
					return false, nil, nil
				}
				// A concurrent writer removes the marker and bumps the resourceVersion.
				pvc := newTestPVC(nil)
				pvc.ResourceVersion = "2"
				_ = client.Tracker().Update(schema.GroupVersionResource{Version: "v1",
					Resource: "persistentvolumeclaims"}, pvc, "ns1")
				return true, nil, conflict()
			})
		// Registered last so it runs first and sees every attempt, including the conflicting one.
		bodies := capturePVCPatches(client)
		var seen []map[string]string
		_, err := ConditionallyPatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			func(_ context.Context, pvc *v1.PersistentVolumeClaim) (PVCAnnotationPatch, error) {
				seen = append(seen, pvc.Annotations)
				return setA, nil
			})
		assert.NoError(t, err)
		assert.Equal(t, []map[string]string{{"marker": ""}, nil}, seen)
		assert.Len(t, *bodies, 2)
		meta := (*bodies)[1]["metadata"].(map[string]interface{})
		assert.Equal(t, "2", meta["resourceVersion"])
	})

	t.Run("persistent 409 is bounded and reports a conflict", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(nil))
		client.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, conflict() })
		calls := 0
		_, err := ConditionallyPatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			func(context.Context, *v1.PersistentVolumeClaim) (PVCAnnotationPatch, error) {
				calls++
				return setA, nil
			})
		assert.Error(t, err)
		assert.True(t, apierrors.IsConflict(err))
		assert.Equal(t, retry.DefaultRetry.Steps, calls)
	})

	t.Run("check error aborts without patching or retrying", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(nil))
		bodies := capturePVCPatches(client)
		calls := 0
		checkErr := errors.New("blocked")
		_, err := ConditionallyPatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			func(context.Context, *v1.PersistentVolumeClaim) (PVCAnnotationPatch, error) {
				calls++
				return PVCAnnotationPatch{}, checkErr
			})
		assert.ErrorIs(t, err, checkErr)
		assert.Equal(t, 1, calls)
		assert.Empty(t, *bodies)
	})

	t.Run("conflict returned by check is not retried", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(nil))
		bodies := capturePVCPatches(client)
		calls := 0
		conflict := apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"}, "pvc-1", errors.New("x"))
		_, err := ConditionallyPatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			func(context.Context, *v1.PersistentVolumeClaim) (PVCAnnotationPatch, error) {
				calls++
				return PVCAnnotationPatch{}, conflict
			})
		assert.True(t, apierrors.IsConflict(err))
		assert.Equal(t, 1, calls)
		assert.Empty(t, *bodies)
	})

	t.Run("empty patch writes nothing and returns the PVC", func(t *testing.T) {
		client := k8sfake.NewClientset(newTestPVC(map[string]string{"a": "1"}))
		bodies := capturePVCPatches(client)
		pvc, err := ConditionallyPatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			func(context.Context, *v1.PersistentVolumeClaim) (PVCAnnotationPatch, error) {
				return PVCAnnotationPatch{}, nil
			})
		assert.NoError(t, err)
		assert.Equal(t, "1", pvc.Annotations["a"])
		assert.Empty(t, *bodies)
	})

	t.Run("missing PVC returns NotFound without retrying", func(t *testing.T) {
		client := k8sfake.NewClientset()
		calls := 0
		_, err := ConditionallyPatchPVCAnnotations(ctx, client, "ns1", "pvc-1",
			func(context.Context, *v1.PersistentVolumeClaim) (PVCAnnotationPatch, error) {
				calls++
				return setA, nil
			})
		assert.True(t, apierrors.IsNotFound(err))
		assert.Equal(t, 0, calls)
	})
}

func TestConditionallyPatchPVCMetadata(t *testing.T) {
	ctx := context.TODO()
	const fin = "cns.vmware.com/pvc-protection"
	pvcWith := func(annotations map[string]string, finalizers ...string) *v1.PersistentVolumeClaim {
		pvc := newTestPVC(annotations)
		pvc.Finalizers = finalizers
		return pvc
	}
	fixed := func(p PVCMetadataPatch) PVCMetadataCheck {
		return func(context.Context, *v1.PersistentVolumeClaim) (PVCMetadataPatch, error) { return p, nil }
	}

	t.Run("adds a key and a finalizer in one patch with the resourceVersion", func(t *testing.T) {
		client := k8sfake.NewClientset(pvcWith(map[string]string{"keep": "x"}, "other"))
		bodies := capturePVCPatches(client)
		got, err := ConditionallyPatchPVCMetadata(ctx, client, "ns1", "pvc-1", fixed(PVCMetadataPatch{
			Annotations:   PVCAnnotationPatch{Set: map[string]string{"a": ""}},
			AddFinalizers: []string{fin},
		}))
		assert.NoError(t, err)
		assert.Len(t, *bodies, 1)
		meta := (*bodies)[0]["metadata"].(map[string]interface{})
		assert.Equal(t, "1", meta["resourceVersion"])
		assert.Equal(t, map[string]interface{}{"a": ""}, meta["annotations"])
		assert.Equal(t, []interface{}{"other", fin}, meta["finalizers"])
		assert.Equal(t, map[string]string{"keep": "x", "a": ""}, got.Annotations)
		assert.Equal(t, []string{"other", fin}, got.Finalizers)
	})

	t.Run("removes a key and the last finalizer", func(t *testing.T) {
		client := k8sfake.NewClientset(pvcWith(map[string]string{"a": ""}, fin))
		got, err := ConditionallyPatchPVCMetadata(ctx, client, "ns1", "pvc-1", fixed(PVCMetadataPatch{
			Annotations:      PVCAnnotationPatch{Remove: []string{"a"}},
			RemoveFinalizers: []string{fin},
		}))
		assert.NoError(t, err)
		assert.NotContains(t, got.Annotations, "a")
		assert.Empty(t, got.Finalizers)
	})

	t.Run("a finalizer already present and nothing else sends no patch", func(t *testing.T) {
		client := k8sfake.NewClientset(pvcWith(nil, fin))
		bodies := capturePVCPatches(client)
		got, err := ConditionallyPatchPVCMetadata(ctx, client, "ns1", "pvc-1",
			fixed(PVCMetadataPatch{AddFinalizers: []string{fin}, RemoveFinalizers: []string{"absent"}}))
		assert.NoError(t, err)
		assert.Empty(t, *bodies)
		assert.Equal(t, []string{fin}, got.Finalizers)
	})

	t.Run("409 re-reads, re-runs the check and succeeds", func(t *testing.T) {
		client := k8sfake.NewClientset(pvcWith(nil))
		patches := 0
		client.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				patches++
				if patches > 1 {
					return false, nil, nil
				}
				// A concurrent writer adds another VM's key.
				pvc := pvcWith(map[string]string{"other-vm": ""})
				pvc.ResourceVersion = "2"
				_ = client.Tracker().Update(schema.GroupVersionResource{Version: "v1",
					Resource: "persistentvolumeclaims"}, pvc, "ns1")
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"},
					"pvc-1", errors.New("the object has been modified"))
			})
		var seen []map[string]string
		_, err := ConditionallyPatchPVCMetadata(ctx, client, "ns1", "pvc-1",
			func(_ context.Context, pvc *v1.PersistentVolumeClaim) (PVCMetadataPatch, error) {
				seen = append(seen, pvc.Annotations)
				return PVCMetadataPatch{AddFinalizers: []string{fin}}, nil
			})
		assert.NoError(t, err)
		assert.Equal(t, []map[string]string{nil, {"other-vm": ""}}, seen)
	})

	t.Run("persistent conflicts wrap the conflict error", func(t *testing.T) {
		client := k8sfake.NewClientset(pvcWith(nil))
		client.PrependReactor("patch", "persistentvolumeclaims",
			func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "persistentvolumeclaims"},
					"pvc-1", errors.New("the object has been modified"))
			})
		_, err := ConditionallyPatchPVCMetadata(ctx, client, "ns1", "pvc-1",
			fixed(PVCMetadataPatch{AddFinalizers: []string{fin}}))
		assert.True(t, apierrors.IsConflict(err), "got %v", err)
	})

	t.Run("a check error stops without patching", func(t *testing.T) {
		client := k8sfake.NewClientset(pvcWith(nil))
		bodies := capturePVCPatches(client)
		checkErr := errors.New("PVC is being deleted")
		_, err := ConditionallyPatchPVCMetadata(ctx, client, "ns1", "pvc-1",
			func(context.Context, *v1.PersistentVolumeClaim) (PVCMetadataPatch, error) {
				return PVCMetadataPatch{}, checkErr
			})
		assert.ErrorIs(t, err, checkErr)
		assert.Empty(t, *bodies)
	})

	t.Run("a finalizer in both lists is rejected", func(t *testing.T) {
		client := k8sfake.NewClientset(pvcWith(nil))
		_, err := ConditionallyPatchPVCMetadata(ctx, client, "ns1", "pvc-1",
			fixed(PVCMetadataPatch{AddFinalizers: []string{fin}, RemoveFinalizers: []string{fin}}))
		assert.ErrorContains(t, err, "both the add and remove lists")
	})
}
