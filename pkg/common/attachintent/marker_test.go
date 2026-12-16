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

	snapv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"github.com/stretchr/testify/assert"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/fakesnapshot"
)

func vscWith(name string, beingCreated bool, readyToUse *bool,
	statusErr *snapv1.VolumeSnapshotError) *snapv1.VolumeSnapshotContent {
	vsc := &snapv1.VolumeSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if beingCreated {
		vsc.Annotations = map[string]string{VolumeSnapshotBeingCreatedAnnotation: "yes"}
	}
	if readyToUse != nil || statusErr != nil {
		vsc.Status = &snapv1.VolumeSnapshotContentStatus{ReadyToUse: readyToUse, Error: statusErr}
	}
	return vsc
}

func boolPtr(b bool) *bool { return &b }

func TestIsSnapshotMarkerStale(t *testing.T) {
	gr := schema.GroupResource{Group: "snapshot.storage.k8s.io", Resource: "volumesnapshotcontents"}
	tests := []struct {
		name     string
		vscName  string
		objects  []runtime.Object
		getErr   error
		wantStal bool
		wantGets int
	}{
		{name: "VSC not found", vscName: "snapcontent-a", wantStal: true, wantGets: 1},
		{name: "ready to use, annotation still set", vscName: "snapcontent-a", wantStal: true, wantGets: 1,
			objects: []runtime.Object{vscWith("snapcontent-a", true, boolPtr(true), nil)}},
		{name: "annotation absent, ready to use unset", vscName: "snapcontent-a", wantStal: true, wantGets: 1,
			objects: []runtime.Object{vscWith("snapcontent-a", false, nil, nil)}},
		{name: "annotation absent, ready to use false", vscName: "snapcontent-a", wantStal: true, wantGets: 1,
			objects: []runtime.Object{vscWith("snapcontent-a", false, boolPtr(false), nil)}},
		{name: "empty name makes no API call", vscName: "", wantStal: true, wantGets: 0},
		{name: "annotation set, no status", vscName: "snapcontent-a", wantStal: false, wantGets: 1,
			objects: []runtime.Object{vscWith("snapcontent-a", true, nil, nil)}},
		{name: "annotation set, not ready", vscName: "snapcontent-a", wantStal: false, wantGets: 1,
			objects: []runtime.Object{vscWith("snapcontent-a", true, boolPtr(false), nil)}},
		{name: "annotation set, status error is not final", vscName: "snapcontent-a", wantStal: false, wantGets: 1,
			objects: []runtime.Object{vscWith("snapcontent-a", true, boolPtr(false),
				&snapv1.VolumeSnapshotError{Message: stringPtr("timed out")})}},
		{name: "forbidden is live", vscName: "snapcontent-a", wantStal: false, wantGets: 1,
			getErr: apierrors.NewForbidden(gr, "snapcontent-a", errors.New("no access"))},
		{name: "server timeout is live", vscName: "snapcontent-a", wantStal: false, wantGets: 1,
			getErr: apierrors.NewServerTimeout(gr, "get", 1)},
		{name: "plain error is live", vscName: "snapcontent-a", wantStal: false, wantGets: 1,
			getErr: errors.New("connection refused")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := fakesnapshot.NewClientset(tc.objects...)
			if tc.getErr != nil {
				client.PrependReactor("get", "volumesnapshotcontents",
					func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, tc.getErr })
			}
			got := IsSnapshotMarkerStale(context.Background(), client.SnapshotV1(), tc.vscName)
			assert.Equal(t, tc.wantStal, got)
			gets := 0
			for _, a := range client.Actions() {
				if a.Matches("get", "volumesnapshotcontents") {
					gets++
				}
			}
			assert.Equal(t, tc.wantGets, gets)
		})
	}
}

func stringPtr(s string) *string { return &s }

func TestVSCNameFromSnapshottingKey(t *testing.T) {
	tests := []struct {
		key      string
		wantName string
		wantOK   bool
	}{
		{key: "cns.vmware.com/snapshotting-snapcontent-1", wantName: "snapcontent-1", wantOK: true},
		{key: SnapshottingPrefix, wantName: "", wantOK: true},
		{key: "cns.vmware.com/usedby-vm-uuid-1", wantOK: false},
		{key: "example.com/cns.vmware.com/snapshotting-x", wantOK: false},
		{key: "other.io/snapshotting-snapcontent-1", wantOK: false},
		{key: "", wantOK: false},
	}
	for _, tc := range tests {
		t.Run(tc.key, func(t *testing.T) {
			name, ok := VSCNameFromSnapshottingKey(tc.key)
			assert.Equal(t, tc.wantOK, ok)
			assert.Equal(t, tc.wantName, name)
		})
	}
}
