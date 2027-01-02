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

package k8sorchestrator

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
)

func fssConfigMap(data map[string]string) *v1.ConfigMap {
	return &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: cnsconfig.DefaultSupervisorFSSConfigMapName,
		Namespace: cnsconfig.DefaultCSINamespace}, Data: data}
}

func fssData(t *testing.T, c *K8sOrchestrator) map[string]string {
	t.Helper()
	cm, err := c.k8sClient.CoreV1().ConfigMaps(cnsconfig.DefaultCSINamespace).Get(context.Background(),
		cnsconfig.DefaultSupervisorFSSConfigMapName, metav1.GetOptions{})
	require.NoError(t, err)
	return cm.Data
}

func TestSetFSS(t *testing.T) {
	ctx := context.Background()

	t.Run("DisableFSS keeps other flags", func(t *testing.T) {
		c := &K8sOrchestrator{k8sClient: fake.NewClientset(fssConfigMap(map[string]string{"a": "true", "b": "true"}))}
		require.NoError(t, c.DisableFSS(ctx, "b"))
		require.Equal(t, map[string]string{"a": "true", "b": "false"}, fssData(t, c))
	})

	t.Run("EnableFSS on a config map with no data", func(t *testing.T) {
		c := &K8sOrchestrator{k8sClient: fake.NewClientset(fssConfigMap(nil))}
		require.NoError(t, c.EnableFSS(ctx, "a"))
		require.Equal(t, map[string]string{"a": "true"}, fssData(t, c))
	})

	t.Run("retries on conflict", func(t *testing.T) {
		client := fake.NewClientset(fssConfigMap(map[string]string{"a": "true"}))
		updates := 0
		client.PrependReactor("update", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
			updates++
			if updates == 1 {
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"},
					cnsconfig.DefaultSupervisorFSSConfigMapName, errors.New("changed by another writer"))
			}
			return false, nil, nil
		})
		c := &K8sOrchestrator{k8sClient: client}
		require.NoError(t, c.DisableFSS(ctx, "a"))
		require.Equal(t, 2, updates)
		require.Equal(t, map[string]string{"a": "false"}, fssData(t, c))
	})

	t.Run("missing config map", func(t *testing.T) {
		c := &K8sOrchestrator{k8sClient: fake.NewClientset()}
		require.True(t, apierrors.IsNotFound(c.DisableFSS(ctx, "a")))
	})
}
