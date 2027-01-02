//go:build windows
// +build windows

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

package mounter

import (
	"context"
	"errors"
	"reflect"
	"testing"

	disk "github.com/kubernetes-csi/csi-proxy/v2/pkg/disk"
	volume "github.com/kubernetes-csi/csi-proxy/v2/pkg/volume"
)

// callLog records the csi-proxy calls made by the code under test, in order, so tests can
// assert the order of calls and not only that they happened.
type callLog struct {
	calls []string
}

func (c *callLog) add(call string) { c.calls = append(c.calls, call) }

// fakeDiskClient implements the disk calls used by FormatAndMount. Any other call panics,
// because the embedded interface is nil.
type fakeDiskClient struct {
	disk.Interface
	log *callLog

	// readOnly is the attribute returned by each GetDiskReadOnly call, in order.
	// The last value is repeated once the list is used up. An empty list means writable.
	readOnly []bool
	// getErrOnCall makes the Nth GetDiskReadOnly call (1-based) fail. 0 means never.
	getErrOnCall int
	getErr       error
	setErr       error

	getCalls int
}

func (f *fakeDiskClient) GetDiskReadOnly(_ context.Context,
	_ *disk.GetDiskReadOnlyRequest) (*disk.GetDiskReadOnlyResponse, error) {
	f.getCalls++
	f.log.add("GetDiskReadOnly")
	if f.getErr != nil && (f.getErrOnCall == 0 || f.getErrOnCall == f.getCalls) {
		return nil, f.getErr
	}
	if len(f.readOnly) == 0 {
		return &disk.GetDiskReadOnlyResponse{IsReadOnly: false}, nil
	}
	i := min(f.getCalls-1, len(f.readOnly)-1)
	return &disk.GetDiskReadOnlyResponse{IsReadOnly: f.readOnly[i]}, nil
}

func (f *fakeDiskClient) SetDiskReadOnly(_ context.Context,
	req *disk.SetDiskReadOnlyRequest) (*disk.SetDiskReadOnlyResponse, error) {
	f.log.add("SetDiskReadOnly")
	if req.IsReadOnly {
		return nil, errors.New("test expects the read-only attribute to be cleared, not set")
	}
	if f.setErr != nil {
		return nil, f.setErr
	}
	return &disk.SetDiskReadOnlyResponse{}, nil
}

func (f *fakeDiskClient) PartitionDisk(_ context.Context,
	_ *disk.PartitionDiskRequest) (*disk.PartitionDiskResponse, error) {
	f.log.add("PartitionDisk")
	return &disk.PartitionDiskResponse{}, nil
}

func (f *fakeDiskClient) SetDiskState(_ context.Context,
	_ *disk.SetDiskStateRequest) (*disk.SetDiskStateResponse, error) {
	f.log.add("SetDiskState")
	return &disk.SetDiskStateResponse{}, nil
}

// fakeVolumeClient implements the volume calls used by FormatAndMount.
type fakeVolumeClient struct {
	volume.Interface
	log *callLog
}

func (f *fakeVolumeClient) ListVolumesOnDisk(_ context.Context,
	_ *volume.ListVolumesOnDiskRequest) (*volume.ListVolumesOnDiskResponse, error) {
	f.log.add("ListVolumesOnDisk")
	return &volume.ListVolumesOnDiskResponse{VolumeIDs: []string{"vol-1"}}, nil
}

func (f *fakeVolumeClient) IsVolumeFormatted(_ context.Context,
	_ *volume.IsVolumeFormattedRequest) (*volume.IsVolumeFormattedResponse, error) {
	f.log.add("IsVolumeFormatted")
	return &volume.IsVolumeFormattedResponse{Formatted: true}, nil
}

func (f *fakeVolumeClient) MountVolume(_ context.Context,
	_ *volume.MountVolumeRequest) (*volume.MountVolumeResponse, error) {
	f.log.add("MountVolume")
	return &volume.MountVolumeResponse{}, nil
}

func newTestMounter(d *fakeDiskClient) (*csiProxyMounter, *callLog) {
	log := &callLog{}
	d.log = log
	return &csiProxyMounter{
		DiskClient:   d,
		VolumeClient: &fakeVolumeClient{log: log},
		Ctx:          context.Background(),
	}, log
}

func TestEnsureDiskWritable(t *testing.T) {
	tests := []struct {
		name        string
		client      *fakeDiskClient
		wantCleared bool
		wantErr     bool
		wantCalls   []string
	}{
		{
			name:      "writable disk is left alone",
			client:    &fakeDiskClient{readOnly: []bool{false}},
			wantCalls: []string{"GetDiskReadOnly"},
		},
		{
			name:      "fake with no values reports a writable disk",
			client:    &fakeDiskClient{},
			wantCalls: []string{"GetDiskReadOnly"},
		},
		{
			name:        "read-only disk is cleared and verified",
			client:      &fakeDiskClient{readOnly: []bool{true, false}},
			wantCleared: true,
			wantCalls:   []string{"GetDiskReadOnly", "SetDiskReadOnly", "GetDiskReadOnly"},
		},
		{
			name:      "failure to read the attribute is an error",
			client:    &fakeDiskClient{getErr: errors.New("wmi query failed")},
			wantErr:   true,
			wantCalls: []string{"GetDiskReadOnly"},
		},
		{
			name:      "failure to clear the attribute is an error",
			client:    &fakeDiskClient{readOnly: []bool{true}, setErr: errors.New("access denied")},
			wantErr:   true,
			wantCalls: []string{"GetDiskReadOnly", "SetDiskReadOnly"},
		},
		{
			name:      "disk still read-only after clearing is an error",
			client:    &fakeDiskClient{readOnly: []bool{true, true}},
			wantErr:   true,
			wantCalls: []string{"GetDiskReadOnly", "SetDiskReadOnly", "GetDiskReadOnly"},
		},
		{
			name: "failure to verify after clearing is an error",
			client: &fakeDiskClient{readOnly: []bool{true}, getErr: errors.New("wmi query failed"),
				getErrOnCall: 2},
			wantErr:   true,
			wantCalls: []string{"GetDiskReadOnly", "SetDiskReadOnly", "GetDiskReadOnly"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, log := newTestMounter(tt.client)
			cleared, err := m.ensureDiskWritable(context.Background(), 3)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ensureDiskWritable() error = %v, wantErr %v", err, tt.wantErr)
			}
			if cleared != tt.wantCleared {
				t.Errorf("ensureDiskWritable() cleared = %v, want %v", cleared, tt.wantCleared)
			}
			if !reflect.DeepEqual(log.calls, tt.wantCalls) {
				t.Errorf("calls = %v, want %v", log.calls, tt.wantCalls)
			}
		})
	}
}

// TestFormatAndMountOrder pins down the order of calls in FormatAndMount. The read-only attribute
// must be cleared before the volume is mounted, because Windows decides whether a volume is
// read-only when it mounts it, and the existing partition and online steps must keep their order.
func TestFormatAndMountOrder(t *testing.T) {
	tests := []struct {
		name         string
		client       *fakeDiskClient
		makeWritable bool
		wantErr      bool
		wantCalls    []string
	}{
		{
			name:         "writable disk: one extra read before partition and one after online",
			client:       &fakeDiskClient{readOnly: []bool{false}},
			makeWritable: true,
			wantCalls: []string{
				"GetDiskReadOnly", "PartitionDisk", "SetDiskState", "GetDiskReadOnly",
				"ListVolumesOnDisk", "IsVolumeFormatted", "MountVolume",
			},
		},
		{
			name:         "read-only disk is cleared before partition and the mount",
			client:       &fakeDiskClient{readOnly: []bool{true, false, false}},
			makeWritable: true,
			wantCalls: []string{
				"GetDiskReadOnly", "SetDiskReadOnly", "GetDiskReadOnly",
				"PartitionDisk", "SetDiskState", "GetDiskReadOnly",
				"ListVolumesOnDisk", "IsVolumeFormatted", "MountVolume",
			},
		},
		{
			name:         "failure before partition is tolerated, the check after online decides",
			client:       &fakeDiskClient{getErr: errors.New("disk is offline"), getErrOnCall: 1},
			makeWritable: true,
			wantCalls: []string{
				"GetDiskReadOnly", "PartitionDisk", "SetDiskState", "GetDiskReadOnly",
				"ListVolumesOnDisk", "IsVolumeFormatted", "MountVolume",
			},
		},
		{
			name:         "disk that cannot be made writable is never mounted",
			client:       &fakeDiskClient{readOnly: []bool{true}, setErr: errors.New("access denied")},
			makeWritable: true,
			wantErr:      true,
			wantCalls: []string{
				"GetDiskReadOnly", "SetDiskReadOnly",
				"PartitionDisk", "SetDiskState", "GetDiskReadOnly", "SetDiskReadOnly",
			},
		},
		{
			name:         "volume meant to stay read-only: no read-only calls at all",
			client:       &fakeDiskClient{readOnly: []bool{true}},
			makeWritable: false,
			wantCalls: []string{
				"PartitionDisk", "SetDiskState",
				"ListVolumesOnDisk", "IsVolumeFormatted", "MountVolume",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, log := newTestMounter(tt.client)
			err := m.FormatAndMount(context.Background(), "3", `c:\staging`, "ntfs", nil, tt.makeWritable)
			if (err != nil) != tt.wantErr {
				t.Fatalf("FormatAndMount() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !reflect.DeepEqual(log.calls, tt.wantCalls) {
				t.Errorf("calls =\n  %v\nwant\n  %v", log.calls, tt.wantCalls)
			}
		})
	}
}
