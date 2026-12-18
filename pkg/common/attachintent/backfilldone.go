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
	"fmt"
	"sync/atomic"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// BackfillDoneConfigMapName is the name of the ConfigMap, in the CSI namespace,
	// that records that the attach-state backfill has finished.
	//
	// The marker is a plain flag with no version. It stays valid because the
	// supports_attached_disk_snapshot_protection capability is never turned off
	// once it is on, and downgrading the driver is not supported. Both would let
	// attachments be made without usedby annotations after the marker was written.
	// The attached-volume-snapshot-protection FSS is a testing toggle: turning it
	// off after the backfill finished makes the marker stale, so reset as below
	// before turning it on again.
	//
	// To run the backfill again, delete the ConfigMap and restart the controller
	// pods. The backfill only starts at process start, and BackfillDoneReader keeps
	// "done" for the life of the process, so deleting the ConfigMap alone does
	// neither.
	BackfillDoneConfigMapName = "attach-state-backfill"
	// BackfillDoneKey is the ConfigMap data key that holds the done marker.
	BackfillDoneKey = "done"
	// BackfillDoneValue is the value of BackfillDoneKey once the backfill has finished.
	BackfillDoneValue = "true"
	// BackfillCompletedAtKey is the ConfigMap data key that holds the completion time
	// (RFC 3339). It is informational only and is not read.
	BackfillCompletedAtKey = "completedAt"
)

// BackfillDoneReader reports whether the attach-state backfill has finished.
// Once it has seen "done" it never reads the ConfigMap again: after the backfill
// has finished, done never goes back to not done while the process runs. Deleting
// or changing the ConfigMap takes effect only after a restart. It is safe for
// concurrent use.
type BackfillDoneReader struct {
	client    kubernetes.Interface
	namespace string
	done      atomic.Bool
}

// NewBackfillDoneReader returns a reader for the backfill ConfigMap in the given namespace.
func NewBackfillDoneReader(client kubernetes.Interface, namespace string) *BackfillDoneReader {
	return &BackfillDoneReader{client: client, namespace: namespace}
}

// IsDone returns true once the backfill ConfigMap says the backfill has finished.
// Any failure to read it, including an API error, is reported as "not done",
// which is the safe side. Only "done" is cached, for the life of the process:
// every call before that reads the ConfigMap again.
func (r *BackfillDoneReader) IsDone(ctx context.Context) bool {
	if r.done.Load() {
		return true
	}
	log := logger.GetLogger(ctx)
	cm, err := r.client.CoreV1().ConfigMaps(r.namespace).Get(ctx, BackfillDoneConfigMapName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Infof("IsDone: ConfigMap %s/%s not found, backfill is not done",
				r.namespace, BackfillDoneConfigMapName)
			return false
		}
		log.Warnf("IsDone: failed to read ConfigMap %s/%s, treating backfill as not done: %v",
			r.namespace, BackfillDoneConfigMapName, err)
		return false
	}
	if !isDone(cm) {
		log.Infof("IsDone: ConfigMap %s/%s does not mark the backfill as done",
			r.namespace, BackfillDoneConfigMapName)
		return false
	}
	log.Infof("IsDone: ConfigMap %s/%s marks the backfill as done, caching the result",
		r.namespace, BackfillDoneConfigMapName)
	r.done.Store(true)
	return true
}

// MarkBackfillDone records that the backfill has finished. It is idempotent: an
// existing ConfigMap that is already marked done is left unchanged. Only the
// backfill calls it, after a full pass with nothing requeued.
func MarkBackfillDone(ctx context.Context, client kubernetes.Interface, namespace string) error {
	log := logger.GetLogger(ctx)
	completedAt := time.Now().UTC().Format(time.RFC3339)
	cms := client.CoreV1().ConfigMaps(namespace)

	cm := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: BackfillDoneConfigMapName, Namespace: namespace},
		Data: map[string]string{
			BackfillDoneKey:        BackfillDoneValue,
			BackfillCompletedAtKey: completedAt,
		},
	}
	log.Infof("MarkBackfillDone: creating ConfigMap %s/%s", namespace, BackfillDoneConfigMapName)
	_, err := cms.Create(ctx, cm, metav1.CreateOptions{})
	if err == nil {
		log.Infof("MarkBackfillDone: created ConfigMap %s/%s", namespace, BackfillDoneConfigMapName)
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("failed to create ConfigMap %s/%s: %w", namespace, BackfillDoneConfigMapName, err)
	}

	existing, err := cms.Get(ctx, BackfillDoneConfigMapName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get ConfigMap %s/%s: %w", namespace, BackfillDoneConfigMapName, err)
	}
	if isDone(existing) {
		log.Infof("MarkBackfillDone: ConfigMap %s/%s already marks the backfill as done",
			namespace, BackfillDoneConfigMapName)
		return nil
	}
	if existing.Data == nil {
		existing.Data = map[string]string{}
	}
	existing.Data[BackfillDoneKey] = BackfillDoneValue
	existing.Data[BackfillCompletedAtKey] = completedAt
	log.Infof("MarkBackfillDone: updating ConfigMap %s/%s", namespace, BackfillDoneConfigMapName)
	if _, err := cms.Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("failed to update ConfigMap %s/%s: %w", namespace, BackfillDoneConfigMapName, err)
	}
	log.Infof("MarkBackfillDone: updated ConfigMap %s/%s", namespace, BackfillDoneConfigMapName)
	return nil
}

// isDone reports whether the ConfigMap carries the done marker.
func isDone(cm *v1.ConfigMap) bool {
	return cm.Data[BackfillDoneKey] == BackfillDoneValue
}
