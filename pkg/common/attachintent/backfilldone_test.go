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

package attachintent

import (
	"context"
	"errors"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const testNamespace = "vmware-system-csi"

func backfillConfigMap(data map[string]string) *v1.ConfigMap {
	return &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: BackfillDoneConfigMapName, Namespace: testNamespace},
		Data:       data,
	}
}

func failOn(client *fake.Clientset, verb string) {
	client.PrependReactor(verb, "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("injected API error")
	})
}

func countActions(client *fake.Clientset, verb string) int {
	n := 0
	for _, a := range client.Actions() {
		if a.Matches(verb, "configmaps") {
			n++
		}
	}
	return n
}

func TestBackfillDoneReader(t *testing.T) {
	ctx := context.Background()

	t.Run("absent is not done", func(t *testing.T) {
		r := NewBackfillDoneReader(fake.NewSimpleClientset(), testNamespace)
		if r.IsDone(ctx) {
			t.Fatal("expected not done when the ConfigMap is absent")
		}
	})

	t.Run("present and done", func(t *testing.T) {
		client := fake.NewSimpleClientset(backfillConfigMap(map[string]string{BackfillDoneKey: BackfillDoneValue}))
		r := NewBackfillDoneReader(client, testNamespace)
		if !r.IsDone(ctx) {
			t.Fatal("expected done")
		}
	})

	t.Run("present without the done marker", func(t *testing.T) {
		for _, data := range []map[string]string{nil, {BackfillDoneKey: "false"}, {"other": "true"}} {
			r := NewBackfillDoneReader(fake.NewSimpleClientset(backfillConfigMap(data)), testNamespace)
			if r.IsDone(ctx) {
				t.Fatalf("expected not done for data %v", data)
			}
		}
	})

	t.Run("API error is not done and recovers", func(t *testing.T) {
		client := fake.NewSimpleClientset(backfillConfigMap(map[string]string{BackfillDoneKey: BackfillDoneValue}))
		failOn(client, "get")
		r := NewBackfillDoneReader(client, testNamespace)
		if r.IsDone(ctx) {
			t.Fatal("expected not done on an API error")
		}
		client.ReactionChain = client.ReactionChain[1:]
		if !r.IsDone(ctx) {
			t.Fatal("expected done once the API error clears")
		}
	})

	t.Run("done is cached for the life of the process", func(t *testing.T) {
		client := fake.NewSimpleClientset(backfillConfigMap(map[string]string{BackfillDoneKey: BackfillDoneValue}))
		r := NewBackfillDoneReader(client, testNamespace)
		for i := 0; i < 3; i++ {
			if !r.IsDone(ctx) {
				t.Fatal("expected done")
			}
		}
		if got := countActions(client, "get"); got != 1 {
			t.Fatalf("expected 1 ConfigMap read, got %d", got)
		}
	})

	t.Run("deleting the ConfigMap after done needs a restart", func(t *testing.T) {
		client := fake.NewSimpleClientset(backfillConfigMap(map[string]string{BackfillDoneKey: BackfillDoneValue}))
		r := NewBackfillDoneReader(client, testNamespace)
		if !r.IsDone(ctx) {
			t.Fatal("expected done")
		}
		if err := client.CoreV1().ConfigMaps(testNamespace).Delete(ctx, BackfillDoneConfigMapName,
			metav1.DeleteOptions{}); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if !r.IsDone(ctx) {
			t.Fatal("expected the running reader to stay done")
		}
		if NewBackfillDoneReader(client, testNamespace).IsDone(ctx) {
			t.Fatal("expected a new reader, as after a restart, to see not done")
		}
	})

	t.Run("not done is not cached", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		r := NewBackfillDoneReader(client, testNamespace)
		if r.IsDone(ctx) {
			t.Fatal("expected not done")
		}
		if err := MarkBackfillDone(ctx, client, testNamespace); err != nil {
			t.Fatal(err)
		}
		if !r.IsDone(ctx) {
			t.Fatal("expected done after the ConfigMap was written")
		}
	})
}

func TestMarkBackfillDone(t *testing.T) {
	ctx := context.Background()

	t.Run("creates the ConfigMap", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		if err := MarkBackfillDone(ctx, client, testNamespace); err != nil {
			t.Fatal(err)
		}
		cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, BackfillDoneConfigMapName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if cm.Data[BackfillDoneKey] != BackfillDoneValue || cm.Data[BackfillCompletedAtKey] == "" {
			t.Fatalf("unexpected data %v", cm.Data)
		}
	})

	t.Run("updates an existing ConfigMap that is not done", func(t *testing.T) {
		client := fake.NewSimpleClientset(backfillConfigMap(map[string]string{BackfillDoneKey: "false", "keep": "me"}))
		if err := MarkBackfillDone(ctx, client, testNamespace); err != nil {
			t.Fatal(err)
		}
		cm, _ := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, BackfillDoneConfigMapName, metav1.GetOptions{})
		if cm.Data[BackfillDoneKey] != BackfillDoneValue || cm.Data["keep"] != "me" {
			t.Fatalf("unexpected data %v", cm.Data)
		}
	})

	t.Run("updates an existing ConfigMap with no data", func(t *testing.T) {
		client := fake.NewSimpleClientset(backfillConfigMap(nil))
		if err := MarkBackfillDone(ctx, client, testNamespace); err != nil {
			t.Fatal(err)
		}
		cm, _ := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, BackfillDoneConfigMapName, metav1.GetOptions{})
		if cm.Data[BackfillDoneKey] != BackfillDoneValue {
			t.Fatalf("unexpected data %v", cm.Data)
		}
	})

	t.Run("already done is left unchanged", func(t *testing.T) {
		client := fake.NewSimpleClientset(backfillConfigMap(map[string]string{BackfillDoneKey: BackfillDoneValue}))
		if err := MarkBackfillDone(ctx, client, testNamespace); err != nil {
			t.Fatal(err)
		}
		if got := countActions(client, "update"); got != 0 {
			t.Fatalf("expected no update, got %d", got)
		}
	})

	t.Run("create error is returned", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		failOn(client, "create")
		if err := MarkBackfillDone(ctx, client, testNamespace); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("update error is returned", func(t *testing.T) {
		client := fake.NewSimpleClientset(backfillConfigMap(map[string]string{BackfillDoneKey: "false"}))
		failOn(client, "update")
		if err := MarkBackfillDone(ctx, client, testNamespace); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("round trip with the reader", func(t *testing.T) {
		client := fake.NewSimpleClientset()
		if err := MarkBackfillDone(ctx, client, testNamespace); err != nil {
			t.Fatal(err)
		}
		if !NewBackfillDoneReader(client, testNamespace).IsDone(ctx) {
			t.Fatal("expected done")
		}
	})
}
