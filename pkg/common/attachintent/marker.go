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
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	snapv1client "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned/typed/volumesnapshot/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// VolumeSnapshotBeingCreatedAnnotation is set on a VolumeSnapshotContent by the
// external-snapshotter before it calls CreateSnapshot. The external-snapshotter
// clears it only when CreateSnapshot returns a final result, so while it is set
// the CNS snapshot task may still be running.
const VolumeSnapshotBeingCreatedAnnotation = "snapshot.storage.kubernetes.io/volumesnapshot-being-created"

// VSCNameFromSnapshottingKey returns the VolumeSnapshotContent name in a
// snapshot marker key ("cns.vmware.com/snapshotting-<VolumeSnapshotContent name>").
// ok is false when the key is not a snapshot marker key. A key that is only the
// prefix returns an empty name and ok true.
func VSCNameFromSnapshottingKey(key string) (vscName string, ok bool) {
	name, found := strings.CutPrefix(key, SnapshottingPrefix)
	if !found {
		return "", false
	}
	return name, true
}

// IsSnapshotMarkerStale returns true when the snapshot marker for the named
// VolumeSnapshotContent no longer protects a running snapshot, so it may be
// ignored and removed. A marker is stale when the VolumeSnapshotContent does not
// exist, is ready to use, or no longer has VolumeSnapshotBeingCreatedAnnotation.
//
// It returns false whenever the state cannot be established, for example on a
// read error, so that a snapshot that may still be running is never overlooked.
// It does not change anything and does not check the capability; callers do that.
func IsSnapshotMarkerStale(ctx context.Context, vscGetter snapv1client.VolumeSnapshotContentsGetter,
	vscName string) bool {
	log := logger.GetLogger(ctx)

	if vscName == "" {
		// No VolumeSnapshotContent can have an empty name, so nothing can ever
		// finish this marker. Treating it as live would block attaches forever.
		log.Warnf("Snapshot marker has an empty VolumeSnapshotContent name, treating it as stale")
		return true
	}

	vsc, err := vscGetter.VolumeSnapshotContents().Get(ctx, vscName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		log.Infof("Snapshot marker for VolumeSnapshotContent %q is stale: it does not exist", vscName)
		return true
	}
	if err != nil {
		log.Warnf("Failed to read VolumeSnapshotContent %q, treating its snapshot marker as live. Err: %v",
			vscName, err)
		return false
	}

	if vsc.Status != nil && vsc.Status.ReadyToUse != nil && *vsc.Status.ReadyToUse {
		log.Infof("Snapshot marker for VolumeSnapshotContent %q is stale: it is ready to use", vscName)
		return true
	}
	if _, found := vsc.Annotations[VolumeSnapshotBeingCreatedAnnotation]; !found {
		log.Infof("Snapshot marker for VolumeSnapshotContent %q is stale: it has no %s annotation",
			vscName, VolumeSnapshotBeingCreatedAnnotation)
		return true
	}
	log.Infof("Snapshot marker for VolumeSnapshotContent %q is live: the snapshot has no final result yet", vscName)
	return false
}
