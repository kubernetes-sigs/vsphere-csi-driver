package wcp

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/unittestcommon"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
)

func TestIsSharedRawBlockRequest(t *testing.T) {
	ctx := context.Background()
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })

	for _, enabled := range []bool{false, true} {
		orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		assert.NoError(t, err)
		commonco.ContainerOrchestratorUtility = orchestrator
		if enabled {
			assert.NoError(t, orchestrator.EnableFSS(ctx, common.SharedDiskFss))
		}
		for _, mode := range []csi.VolumeCapability_AccessMode_Mode{
			csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
			csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER,
			csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
		} {
			block := &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
				AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
			}
			mount := &csi.VolumeCapability{
				AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
				AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
			}
			want := enabled && mode != csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER
			assert.Equal(t, want, isSharedRawBlockRequest(ctx, []*csi.VolumeCapability{block}),
				"block mode=%s shared disk enabled=%t", mode, enabled)
			assert.False(t, isSharedRawBlockRequest(ctx, []*csi.VolumeCapability{mount}),
				"mount mode=%s shared disk enabled=%t", mode, enabled)
			assert.Equal(t, want, isSharedRawBlockRequest(ctx, []*csi.VolumeCapability{mount, block}),
				"mixed capabilities mode=%s shared disk enabled=%t", mode, enabled)
		}
		assert.False(t, isSharedRawBlockRequest(ctx, nil))
	}
}

func TestGetPodVMUUID(t *testing.T) {
	containerOrchOriginal := commonco.ContainerOrchestratorUtility
	commonco.ContainerOrchestratorUtility = &unittestcommon.FakeK8SOrchestrator{}
	newK8sClientOriginal := newK8sClient
	defer func() {
		newK8sClient = newK8sClientOriginal
		commonco.ContainerOrchestratorUtility = containerOrchOriginal
	}()

	t.Run("WhenPVCDoesNotExist", func(t *testing.T) {
		// Execute
		_, err := getPodVMUUID(context.Background(), "invalid-mock-volume", "")

		// Verify
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "failed to get PVC name")
	})

	t.Run("WhenCreatingK8sClientFails", func(t *testing.T) {
		// Setup
		newK8sClient = func(ctx context.Context) (kubernetes.Interface, error) {
			return nil, assert.AnError
		}

		// Execute
		_, err := getPodVMUUID(context.Background(), "mock-volume-id", "mock-node-name")

		// Verify
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "failed to create kubernetes client")
	})

	t.Run("WhenListingPodsFails", func(t *testing.T) {
		// Setup
		newK8sClient = func(ctx context.Context) (kubernetes.Interface, error) {
			c := fake.Clientset{}
			c.PrependReactor("list", "pods",
				func(action k8stesting.Action) (handled bool, ret runtime.Object, err error) {
					return true, nil, assert.AnError
				},
			)
			return &c, nil
		}

		// Assert
		_, err := getPodVMUUID(context.Background(), "mock-volume-id", "mock-node-name")

		// Verify
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "listing pods in the namespace \"mock-namespace\" failed")
	})

	t.Run("WhenPodNotFound", func(t *testing.T) {
		// Setup
		newK8sClient = func(ctx context.Context) (kubernetes.Interface, error) {
			c := fake.Clientset{}
			c.PrependReactor("list", "pods",
				func(action k8stesting.Action) (handled bool, ret runtime.Object, err error) {
					return true, nil, nil // No pods found
				},
			)
			return &c, nil
		}

		// Execute
		_, err := getPodVMUUID(context.Background(), "mock-volume-id", "mock-node-name")

		// Verify
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "failed to find pod for pvc")
	})

	t.Run("WhenPodDoesNotHaveVMUUIDAnn", func(t *testing.T) {
		// Setup
		newK8sClient = func(ctx context.Context) (kubernetes.Interface, error) {
			// register a few pods
			p1 := newMockPod("mock-pod", "mock-namespace", "mock-node-name",
				[]string{"mock-pvc"}, nil, v1.PodPending)
			p2 := newMockPod("mock-pod-2", "mock-namespace", "mock-node-name-2",
				nil, nil, v1.PodRunning)
			p3 := newMockPod("mock-pod-3", "mock-namespace", "mock-node-name-3",
				[]string{"mock-pvc2"}, map[string]string{"vmUUID": "mock-vm-uuid-2"}, v1.PodRunning)
			return fake.NewClientset(p1, p2, p3), nil
		}

		// Execute
		_, err := getPodVMUUID(context.Background(), "mock-volume-id", "mock-node-name")

		// Verify
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "\"vmware-system-vm-uuid\" annotation not found on pod \"mock-pod\"")
	})

	t.Run("WhenPodFoundWithVMUUID", func(t *testing.T) {
		// Setup
		newK8sClient = func(ctx context.Context) (kubernetes.Interface, error) {
			// register a few pods
			p1 := newMockPod("mock-pod", "mock-namespace", "mock-node-name",
				[]string{"mock-pvc"}, map[string]string{"vmware-system-vm-uuid": "mock-vm-uuid"}, v1.PodPending)
			p2 := newMockPod("mock-pod-2", "mock-namespace", "mock-node-name-2",
				nil, nil, v1.PodRunning)
			p3 := newMockPod("mock-pod-3", "mock-namespace", "mock-node-name-3",
				[]string{"mock-pvc2"}, map[string]string{"vmUUID": "mock-vm-uuid-2"}, v1.PodRunning)
			return fake.NewClientset(p1, p2, p3), nil
		}

		// Execute
		vmUUID, err := getPodVMUUID(context.Background(), "mock-volume-id", "mock-node-name")

		// Verify
		assert.Nil(t, err)
		assert.Equal(t, "mock-vm-uuid", vmUUID)
	})
}

func newMockPod(name, namespace, nodeName string, volumes []string,
	annotations map[string]string, phase v1.PodPhase) *v1.Pod {
	vols := make([]v1.Volume, len(volumes))
	for i, vol := range volumes {
		vols[i] = v1.Volume{
			Name: vol,
			VolumeSource: v1.VolumeSource{
				PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{
					ClaimName: vol,
				},
			},
		}
	}
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Annotations: annotations,
		},
		Spec: v1.PodSpec{
			NodeName: nodeName,
			Volumes:  vols,
		},
		Status: v1.PodStatus{
			Phase: phase,
		},
	}
}

func TestGetSnapshotLimitForNamespace(t *testing.T) {
	t.Run("WhenConfigMapExists_ValidValue", func(t *testing.T) {
		// Setup
		cm := &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      common.ConfigMapCSILimits,
				Namespace: "test-namespace",
			},
			Data: map[string]string{
				common.ConfigMapKeyMaxSnapshotsPerVolume: "5",
			},
		}
		fakeClient := fake.NewClientset(cm)

		// Execute
		limit, err := getSnapshotLimitForNamespace(context.Background(), fakeClient, "test-namespace")

		// Verify
		assert.Nil(t, err)
		assert.Equal(t, 5, limit)
	})

	t.Run("WhenConfigMapExists_ValueEqualsMax", func(t *testing.T) {
		// Setup
		cm := &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      common.ConfigMapCSILimits,
				Namespace: "test-namespace",
			},
			Data: map[string]string{
				common.ConfigMapKeyMaxSnapshotsPerVolume: "32",
			},
		}
		fakeClient := fake.NewClientset(cm)

		// Execute
		limit, err := getSnapshotLimitForNamespace(context.Background(), fakeClient, "test-namespace")

		// Verify
		assert.Nil(t, err)
		assert.Equal(t, 32, limit)
	})

	t.Run("WhenConfigMapExists_ValueExceedsMax", func(t *testing.T) {
		// Setup
		cm := &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      common.ConfigMapCSILimits,
				Namespace: "test-namespace",
			},
			Data: map[string]string{
				common.ConfigMapKeyMaxSnapshotsPerVolume: "50",
			},
		}
		fakeClient := fake.NewClientset(cm)

		// Execute
		limit, err := getSnapshotLimitForNamespace(context.Background(), fakeClient, "test-namespace")

		// Verify
		assert.Nil(t, err)
		assert.Equal(t, 32, limit) // Should be capped to absolute max
	})

	t.Run("WhenConfigMapExists_ValueIsZero", func(t *testing.T) {
		// Setup
		cm := &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      common.ConfigMapCSILimits,
				Namespace: "test-namespace",
			},
			Data: map[string]string{
				common.ConfigMapKeyMaxSnapshotsPerVolume: "0",
			},
		}
		fakeClient := fake.NewClientset(cm)

		// Execute
		limit, err := getSnapshotLimitForNamespace(context.Background(), fakeClient, "test-namespace")

		// Verify
		assert.Nil(t, err)
		assert.Equal(t, 0, limit) // 0 means block all snapshots
	})

	t.Run("WhenConfigMapExists_ValueIsNegative", func(t *testing.T) {
		// Setup
		cm := &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      common.ConfigMapCSILimits,
				Namespace: "test-namespace",
			},
			Data: map[string]string{
				common.ConfigMapKeyMaxSnapshotsPerVolume: "-5",
			},
		}
		fakeClient := fake.NewClientset(cm)

		// Execute
		_, err := getSnapshotLimitForNamespace(context.Background(), fakeClient, "test-namespace")

		// Verify
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "invalid value")
		assert.Contains(t, err.Error(), "must be a non-negative integer")
	})

	t.Run("WhenConfigMapExists_InvalidFormat", func(t *testing.T) {
		// Setup
		cm := &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      common.ConfigMapCSILimits,
				Namespace: "test-namespace",
			},
			Data: map[string]string{
				common.ConfigMapKeyMaxSnapshotsPerVolume: "abc",
			},
		}
		fakeClient := fake.NewClientset(cm)

		// Execute
		_, err := getSnapshotLimitForNamespace(context.Background(), fakeClient, "test-namespace")

		// Verify
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "invalid value")
		assert.Contains(t, err.Error(), "must be a non-negative integer")
	})

	t.Run("WhenConfigMapExists_MissingKey", func(t *testing.T) {
		// Setup
		cm := &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      common.ConfigMapCSILimits,
				Namespace: "test-namespace",
			},
			Data: map[string]string{}, // ConfigMap exists but key is missing
		}
		fakeClient := fake.NewClientset(cm)

		// Execute
		_, err := getSnapshotLimitForNamespace(context.Background(), fakeClient, "test-namespace")

		// Verify
		assert.NotNil(t, err)
		assert.Contains(t, err.Error(), "missing required key")
	})

	t.Run("WhenConfigMapNotFound", func(t *testing.T) {
		// Setup
		fakeClient := fake.NewClientset() // Empty clientset

		// Execute
		limit, err := getSnapshotLimitForNamespace(context.Background(), fakeClient, "test-namespace")

		// Verify
		assert.Nil(t, err)
		assert.Equal(t, common.DefaultMaxSnapshotsPerVolume, limit) // Should return default (4)
	})
}

// TestValidateCreateBlockReqParamHostLocalPolicy verifies the WCP block-volume parameter validator
// accepts the host-local policy marker only when its value is "true", and continues to accept the
// existing block-volume parameters while rejecting unknown ones.
func TestValidateCreateBlockReqParamHostLocalPolicy(t *testing.T) {
	// The constant is already lowercase; the caller lowercases incoming parameter names too.
	hostLocalParam := common.AttributeHostLocalPolicy
	tests := []struct {
		name      string
		paramName string
		value     string
		want      bool
	}{
		{"hostLocalPolicy true", hostLocalParam, "true", true},
		{"hostLocalPolicy True mixed case", hostLocalParam, "True", true},
		{"hostLocalPolicy false", hostLocalParam, "false", false},
		{"hostLocalPolicy empty", hostLocalParam, "", false},
		{"storagePolicyID accepted", common.AttributeStoragePolicyID, "policy-1", true},
		{"unknown param rejected", "someunknownparam", "true", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, validateCreateBlockReqParam(tt.paramName, tt.value))
		})
	}
}

// TestGetHostMoRefsForHostLocalVolume verifies that the candidate host set for a host-local volume
// is built from the kubernetes.io/hostname values in the accessibility requirement's Preferred
// segments: a single host for Case A (WFFC) and the full set for Case B (Immediate).
func TestGetHostMoRefsForHostLocalVolume(t *testing.T) {
	ctx := context.Background()
	// Reverse map maintained by the orchestrator: node name -> ESX host MoID.
	nodeNameToID := map[string]string{
		"node-a": "host-1",
		"node-b": "host-2",
	}
	// makeReq builds a topology requirement whose Preferred segments carry both the zone and the
	// hostname for each node (zone defaults to zone-1, overridable via zoneFor).
	makeReqZoned := func(zoneFor map[string]string, hostnames ...string) *csi.TopologyRequirement {
		var prefs []*csi.Topology
		for _, h := range hostnames {
			zone := "zone-1"
			if z, ok := zoneFor[h]; ok {
				zone = z
			}
			prefs = append(prefs, &csi.Topology{Segments: map[string]string{
				v1.LabelTopologyZone: zone,
				v1.LabelHostname:     h,
			}})
		}
		return &csi.TopologyRequirement{Preferred: prefs}
	}
	makeReq := func(hostnames ...string) *csi.TopologyRequirement {
		return makeReqZoned(nil, hostnames...)
	}

	t.Run("CaseA_single_host", func(t *testing.T) {
		refs, hostTopo, err := getHostMoRefsForHostLocalVolume(ctx, makeReq("node-a"), nodeNameToID)
		assert.NoError(t, err)
		assert.Equal(t, []vimtypes.ManagedObjectReference{{Type: "HostSystem", Value: "host-1"}}, refs)
		assert.Equal(t, map[string]map[string]string{
			"host-1": {v1.LabelHostname: "node-a", v1.LabelTopologyZone: "zone-1"},
		}, hostTopo)
	})

	t.Run("CaseB_multiple_hosts_distinct_zones", func(t *testing.T) {
		refs, hostTopo, err := getHostMoRefsForHostLocalVolume(ctx,
			makeReqZoned(map[string]string{"node-b": "zone-2"}, "node-a", "node-b"), nodeNameToID)
		assert.NoError(t, err)
		assert.Len(t, refs, 2)
		values := []string{refs[0].Value, refs[1].Value}
		assert.ElementsMatch(t, []string{"host-1", "host-2"}, values)
		assert.Equal(t, "zone-1", hostTopo["host-1"][v1.LabelTopologyZone])
		assert.Equal(t, "zone-2", hostTopo["host-2"][v1.LabelTopologyZone])
	})

	t.Run("duplicate_hostnames_deduped", func(t *testing.T) {
		refs, hostTopo, err := getHostMoRefsForHostLocalVolume(ctx, makeReq("node-a", "node-a"), nodeNameToID)
		assert.NoError(t, err)
		assert.Len(t, refs, 1)
		assert.Len(t, hostTopo, 1)
	})

	t.Run("unresolvable_hostname_errors", func(t *testing.T) {
		_, _, err := getHostMoRefsForHostLocalVolume(ctx, makeReq("node-x"), nodeNameToID)
		assert.Error(t, err)
	})

	t.Run("nil_requirement_errors", func(t *testing.T) {
		_, _, err := getHostMoRefsForHostLocalVolume(ctx, nil, nodeNameToID)
		assert.Error(t, err)
	})

	t.Run("no_hostname_segment_errors", func(t *testing.T) {
		req := &csi.TopologyRequirement{Preferred: []*csi.Topology{
			{Segments: map[string]string{v1.LabelTopologyZone: "zone-1"}},
		}}
		_, _, err := getHostMoRefsForHostLocalVolume(ctx, req, nodeNameToID)
		assert.Error(t, err)
	})
}

// TestGetHostLocalAccessibleTopology verifies the pure lookup of the CNS-selected host's zone +
// hostname from the request-scoped host MoID -> topology map (no vCenter call).
func TestGetHostLocalAccessibleTopology(t *testing.T) {
	ctx := context.Background()
	hostTopo := map[string]map[string]string{
		"host-1": {v1.LabelHostname: "node-a", v1.LabelTopologyZone: "zone-1"},
		"host-2": {v1.LabelHostname: "node-b"}, // incomplete: zone missing
	}

	t.Run("resolved", func(t *testing.T) {
		segments, err := getHostLocalAccessibleTopology(ctx,
			vimtypes.ManagedObjectReference{Type: "HostSystem", Value: "host-1"}, hostTopo)
		assert.NoError(t, err)
		assert.Equal(t, map[string]string{v1.LabelHostname: "node-a", v1.LabelTopologyZone: "zone-1"}, segments)
	})

	t.Run("host_not_in_candidate_set_errors", func(t *testing.T) {
		_, err := getHostLocalAccessibleTopology(ctx,
			vimtypes.ManagedObjectReference{Type: "HostSystem", Value: "host-99"}, hostTopo)
		assert.Error(t, err)
	})

	t.Run("incomplete_topology_errors", func(t *testing.T) {
		_, err := getHostLocalAccessibleTopology(ctx,
			vimtypes.ManagedObjectReference{Type: "HostSystem", Value: "host-2"}, hostTopo)
		assert.Error(t, err)
	})
}

// TestIsHostExclusiveDatastore verifies the host-mount count check used to tell a host-exclusive
// datastore (the backing of a host-local storage policy) apart from a datastore shared across the
// hosts of a cluster.
func TestIsHostExclusiveDatastore(t *testing.T) {
	ctx := context.Background()
	dsInfo := &cnsvsphere.DatastoreInfo{
		Datastore: &cnsvsphere.Datastore{},
		Info:      &vimtypes.DatastoreInfo{Url: "ds:///vmfs/volumes/host-local-1/"},
	}
	hostMount := func(id string) vimtypes.DatastoreHostMount {
		return vimtypes.DatastoreHostMount{
			Key: vimtypes.ManagedObjectReference{Type: "HostSystem", Value: id},
		}
	}

	original := datastoreHostMounts
	t.Cleanup(func() { datastoreHostMounts = original })

	t.Run("single_host_mount_is_host_exclusive", func(t *testing.T) {
		datastoreHostMounts = func(_ context.Context,
			_ *cnsvsphere.DatastoreInfo) ([]vimtypes.DatastoreHostMount, error) {
			return []vimtypes.DatastoreHostMount{hostMount("host-1")}, nil
		}
		hostExclusive, err := isHostExclusiveDatastore(ctx, dsInfo)
		assert.NoError(t, err)
		assert.True(t, hostExclusive)
	})

	t.Run("multiple_host_mounts_is_not_host_exclusive", func(t *testing.T) {
		datastoreHostMounts = func(_ context.Context,
			_ *cnsvsphere.DatastoreInfo) ([]vimtypes.DatastoreHostMount, error) {
			return []vimtypes.DatastoreHostMount{hostMount("host-1"), hostMount("host-2")}, nil
		}
		hostExclusive, err := isHostExclusiveDatastore(ctx, dsInfo)
		assert.NoError(t, err)
		assert.False(t, hostExclusive)
	})

	t.Run("no_host_mounts_errors", func(t *testing.T) {
		datastoreHostMounts = func(_ context.Context,
			_ *cnsvsphere.DatastoreInfo) ([]vimtypes.DatastoreHostMount, error) {
			return nil, nil
		}
		_, err := isHostExclusiveDatastore(ctx, dsInfo)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "no host mounts")
	})

	t.Run("property_fetch_error_is_propagated", func(t *testing.T) {
		datastoreHostMounts = func(_ context.Context,
			_ *cnsvsphere.DatastoreInfo) ([]vimtypes.DatastoreHostMount, error) {
			return nil, assert.AnError
		}
		_, err := isHostExclusiveDatastore(ctx, dsInfo)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "failed to retrieve host mounts")
	})
}

// TestNarrowToSnapshotSourceHost verifies that a host-local restore is pinned to the host owning
// the snapshot's source volume. That host mounts the host-exclusive source datastore, so it is the
// only one that can run the restore copy; leaving the full candidate set lets CNS pick a host that
// cannot see the source datastore, which vpxd rejects with "No common host found between source
// and target datastores".
func TestNarrowToSnapshotSourceHost(t *testing.T) {
	ctx := context.Background()
	hostRef := func(id string) vimtypes.ManagedObjectReference {
		return vimtypes.ManagedObjectReference{Type: "HostSystem", Value: id}
	}
	candidates := []vimtypes.ManagedObjectReference{hostRef("host-1"), hostRef("host-2"), hostRef("host-3")}

	t.Run("narrows_to_the_source_host", func(t *testing.T) {
		narrowed, err := narrowToSnapshotSourceHost(ctx, candidates, hostRef("host-2"))
		assert.NoError(t, err)
		assert.Equal(t, []vimtypes.ManagedObjectReference{hostRef("host-2")}, narrowed)
	})

	t.Run("source_host_outside_the_candidate_set_errors", func(t *testing.T) {
		_, err := narrowToSnapshotSourceHost(ctx, candidates, hostRef("host-99"))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "host-99")
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("empty_candidate_set_errors", func(t *testing.T) {
		_, err := narrowToSnapshotSourceHost(ctx, nil, hostRef("host-1"))
		assert.Error(t, err)
	})
}

// TestResolveHostLocalAccessibleTopologySegments verifies that the PV node-affinity segments for a
// host-local volume are derived correctly for both the ordinary case (from the host CNS reports in
// the placement result) and the linked-clone case, where CNS never reports a selected host because
// only `datastores` (not `hosts`) is supplied for a linked clone create request - the segments must
// instead come from the single candidate host already known from the accessibility requirement.
func TestResolveHostLocalAccessibleTopologySegments(t *testing.T) {
	ctx := context.Background()
	hostTopo := map[string]map[string]string{
		"host-1": {v1.LabelHostname: "node-a", v1.LabelTopologyZone: "zone-1"},
		"host-2": {v1.LabelHostname: "node-b", v1.LabelTopologyZone: "zone-2"},
	}
	hostRef1 := vimtypes.ManagedObjectReference{Type: "HostSystem", Value: "host-1"}
	hostRef2 := vimtypes.ManagedObjectReference{Type: "HostSystem", Value: "host-2"}

	t.Run("ordinary_host_local_uses_selected_host", func(t *testing.T) {
		segments, err := resolveHostLocalAccessibleTopologySegments(ctx, false,
			[]vimtypes.ManagedObjectReference{hostRef1, hostRef2}, hostTopo, &hostRef2, "vol-1")
		assert.NoError(t, err)
		assert.Equal(t, map[string]string{v1.LabelHostname: "node-b", v1.LabelTopologyZone: "zone-2"}, segments)
	})

	t.Run("ordinary_host_local_no_selected_host_errors", func(t *testing.T) {
		_, err := resolveHostLocalAccessibleTopologySegments(ctx, false,
			[]vimtypes.ManagedObjectReference{hostRef1}, hostTopo, nil, "vol-1")
		assert.Error(t, err)
	})

	t.Run("linked_clone_uses_single_candidate_host_ignoring_selected_host", func(t *testing.T) {
		// Linked clone requests never get a selected host back from CNS (nil here), but the segments
		// should still resolve from the sole candidate host.
		segments, err := resolveHostLocalAccessibleTopologySegments(ctx, true,
			[]vimtypes.ManagedObjectReference{hostRef1}, hostTopo, nil, "vol-1")
		assert.NoError(t, err)
		assert.Equal(t, map[string]string{v1.LabelHostname: "node-a", v1.LabelTopologyZone: "zone-1"}, segments)
	})

	t.Run("linked_clone_with_no_candidate_hosts_errors", func(t *testing.T) {
		_, err := resolveHostLocalAccessibleTopologySegments(ctx, true,
			nil, hostTopo, nil, "vol-1")
		assert.Error(t, err)
	})

	t.Run("linked_clone_with_multiple_candidate_hosts_errors", func(t *testing.T) {
		_, err := resolveHostLocalAccessibleTopologySegments(ctx, true,
			[]vimtypes.ManagedObjectReference{hostRef1, hostRef2}, hostTopo, nil, "vol-1")
		assert.Error(t, err)
	})
}

func TestLinkedCloneFallbackRecord(t *testing.T) {
	ctx := context.Background()
	const name, namespace = "pvc-1", "ns-1"
	newPVC := func(annotations map[string]string) *v1.PersistentVolumeClaim {
		return &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace, Labels: map[string]string{"label": "value"}, Annotations: annotations,
		}}
	}
	get := func(t *testing.T, client kubernetes.Interface) *v1.PersistentVolumeClaim {
		t.Helper()
		pvc, err := client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
		assert.NoError(t, err)
		return pvc
	}

	t.Run("a PVC has no record until it is recorded", func(t *testing.T) {
		c := &controller{k8sClient: fake.NewClientset(newPVC(map[string]string{common.AnnKeyLinkedClone: "true"}))}

		recorded, err := c.isLinkedCloneFallbackRecorded(ctx, name, namespace)
		assert.NoError(t, err)
		assert.False(t, recorded)

		assert.NoError(t, c.recordLinkedCloneFallback(ctx, name, namespace))

		recorded, err = c.isLinkedCloneFallbackRecorded(ctx, name, namespace)
		assert.NoError(t, err)
		assert.True(t, recorded)
	})

	t.Run("recording changes nothing else on the PVC, and can be repeated", func(t *testing.T) {
		c := &controller{k8sClient: fake.NewClientset(newPVC(map[string]string{common.AnnKeyLinkedClone: "true"}))}

		assert.NoError(t, c.recordLinkedCloneFallback(ctx, name, namespace))
		assert.NoError(t, c.recordLinkedCloneFallback(ctx, name, namespace))

		pvc := get(t, c.k8sClient)
		assert.Equal(t, map[string]string{
			common.AnnKeyLinkedClone:         "true",
			common.AnnKeyLinkedCloneFallback: "true",
		}, pvc.Annotations)
		assert.Equal(t, map[string]string{"label": "value"}, pvc.Labels)
	})

	t.Run("recording works on a PVC that has no annotations", func(t *testing.T) {
		c := &controller{k8sClient: fake.NewClientset(newPVC(nil))}

		assert.NoError(t, c.recordLinkedCloneFallback(ctx, name, namespace))

		assert.Equal(t, map[string]string{common.AnnKeyLinkedCloneFallback: "true"}, get(t, c.k8sClient).Annotations)
	})

	t.Run("only the value true is a record", func(t *testing.T) {
		c := &controller{k8sClient: fake.NewClientset(newPVC(map[string]string{common.AnnKeyLinkedCloneFallback: "false"}))}

		recorded, err := c.isLinkedCloneFallbackRecorded(ctx, name, namespace)
		assert.NoError(t, err)
		assert.False(t, recorded)
	})

	t.Run("a PVC that does not exist has no record, and cannot get one", func(t *testing.T) {
		c := &controller{k8sClient: fake.NewClientset()}

		recorded, err := c.isLinkedCloneFallbackRecorded(ctx, name, namespace)
		assert.NoError(t, err)
		assert.False(t, recorded)

		assert.Error(t, c.recordLinkedCloneFallback(ctx, name, namespace))
	})

	t.Run("a PVC that is not named has no record, and cannot get one", func(t *testing.T) {
		client := fake.NewClientset(newPVC(nil))
		c := &controller{k8sClient: client}

		for _, pvc := range [][2]string{{"", namespace}, {name, ""}, {"", ""}} {
			recorded, err := c.isLinkedCloneFallbackRecorded(ctx, pvc[0], pvc[1])
			assert.NoError(t, err)
			assert.False(t, recorded)
			assert.Error(t, c.recordLinkedCloneFallback(ctx, pvc[0], pvc[1]))
		}
		assert.Empty(t, get(t, client).Annotations)
	})

	t.Run("errors of the API server are returned", func(t *testing.T) {
		client := fake.NewClientset(newPVC(nil))
		for _, verb := range []string{"get", "patch"} {
			client.PrependReactor(verb, "persistentvolumeclaims",
				func(k8stesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("denied") })
		}
		c := &controller{k8sClient: client}

		_, err := c.isLinkedCloneFallbackRecorded(ctx, name, namespace)
		assert.ErrorContains(t, err, "denied")
		assert.ErrorContains(t, c.recordLinkedCloneFallback(ctx, name, namespace), "denied")
	})
}

// listVolumesInventoryCO keeps the RPC test independent of CNS and Kubernetes.
type listVolumesInventoryCO struct {
	commonco.COCommonInterface
	owners map[string]string
	err    error
}

func (f *listVolumesInventoryCO) GetNodeIDtoNameMap(context.Context) (map[string]string, error) {
	return f.owners, f.err
}
func (f *listVolumesInventoryCO) GetFakeAttachedVolumes(_ context.Context, ids []string) map[string]bool {
	result := make(map[string]bool)
	for _, id := range ids {
		result[id] = false
	}
	return result
}
func (f *listVolumesInventoryCO) GetNodesForVolumes(context.Context, []string) map[string][]string {
	return nil
}

func TestListVolumesVirtualNodeOwnership(t *testing.T) {
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	for _, mode := range []string{"all legacy", "mixed", "all virtual"} {
		t.Run(mode, func(t *testing.T) {
			owners := map[string]string{"host-1": "esx-node-1", "host-2": "esx-node-2", "host-3": "esx-node-3"}
			if mode != "all legacy" {
				owners["host-1"], owners["host-2"] = "virtual-node-domain-c1", "virtual-node-domain-c1"
			}
			if mode == "all virtual" {
				owners["host-3"] = "virtual-node-domain-c1"
			}
			commonco.ContainerOrchestratorUtility = &listVolumesInventoryCO{owners: owners}
			response, err := getVolumeIDToVMMap(context.Background(), []string{"vol-1", "vol-2", "vol-3"},
				map[string]string{"vm-1": "host-1", "vm-2": "host-2", "vm-3": "host-3"},
				map[string]string{"vol-1": "vm-1", "vol-2": "vm-2", "vol-3": "vm-3"})
			assert.NoError(t, err)
			assert.Len(t, response.GetEntries(), 3)
			for _, entry := range response.GetEntries() {
				host := map[string]string{"vol-1": "host-1", "vol-2": "host-2", "vol-3": "host-3"}[entry.Volume.VolumeId]
				assert.Equal(t, []string{owners[host]}, entry.Status.PublishedNodeIds)
			}
		})
	}
}

// A failure to resolve host ownership must fail ListVolumes. Answering from the dedicated
// Nodes alone would publish a mixed cluster in which every VirtualNode volume looks detached,
// which a consumer of published_node_ids can act on.
func TestListVolumesInventoryFailure(t *testing.T) {
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	commonco.ContainerOrchestratorUtility = &listVolumesInventoryCO{
		// A mixed cluster whose dedicated Nodes resolved before the NodeMapping read failed.
		owners: map[string]string{"host-3": "esx-node-3"},
		err:    fmt.Errorf("cannot list NodeMapping resources: connection refused"),
	}
	response, err := getVolumeIDToVMMap(context.Background(), []string{"vol-1", "vol-3"},
		map[string]string{"vm-1": "host-1", "vm-3": "host-3"},
		map[string]string{"vol-1": "vm-1", "vol-3": "vm-3"})
	assert.Error(t, err)
	assert.Nil(t, response)
}

// Attachment resolves the Pod VM by the scheduled Kubernetes Node identity;
// it must not reinterpret a VirtualNode as an ESXi host or require host-local storage.
func TestGetPodVMUUIDStorageFeatureMatrix(t *testing.T) {
	original, originalClient := commonco.ContainerOrchestratorUtility, newK8sClient
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility, newK8sClient = original, originalClient })
	for _, hostLocal := range []bool{false, true} {
		for _, podVMV2 := range []bool{false, true} {
			nodes := []string{"esx-node-1"}
			if podVMV2 {
				nodes = append(nodes, "virtual-node-domain-c1")
			}
			for _, node := range nodes {
				t.Run(fmt.Sprintf("hostLocal=%t/podVMV2=%t/node=%s", hostLocal, podVMV2, node), func(t *testing.T) {
					co, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
					if err != nil {
						t.Fatal(err)
					}
					commonco.ContainerOrchestratorUtility = co
					features := map[string]bool{common.HostLocalStorageSupport: hostLocal, common.PodVMV2Support: podVMV2}
					for feature, enabled := range features {
						if enabled {
							assert.NoError(t, co.EnableFSS(context.Background(), feature))
						}
					}
					client := fake.NewClientset()
					client.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
						list := action.(k8stesting.ListAction)
						assert.Equal(t, "mock-namespace", action.GetNamespace())
						assert.Equal(t, "spec.nodeName="+node+",status.phase=Pending", list.GetListRestrictions().Fields.String())
						pod := newMockPod("consumer", "mock-namespace", node, []string{"mock-pvc"},
							map[string]string{vmwareSystemVMUUIDAnn: "pod-vm-uuid"}, v1.PodPending)
						return true, &v1.PodList{Items: []v1.Pod{*pod}}, nil
					})
					newK8sClient = func(context.Context) (kubernetes.Interface, error) { return client, nil }
					uuid, err := getPodVMUUID(context.Background(), "mock-volume-id", node)
					assert.NoError(t, err)
					assert.Equal(t, "pod-vm-uuid", uuid)
				})
			}
		}
	}
}

func TestGetPVCVolumeAttributesClassName(t *testing.T) {
	ctx := context.Background()
	vacName := "vac1"
	withVAC := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-vac", Namespace: "ns"},
		Spec:       v1.PersistentVolumeClaimSpec{VolumeAttributesClassName: &vacName},
	}
	withoutVAC := &v1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "pvc-no-vac", Namespace: "ns"}}
	k8sClient := fake.NewClientset(withVAC, withoutVAC)

	t.Run("PVC with VAC", func(t *testing.T) {
		got, err := getPVCVolumeAttributesClassName(ctx, k8sClient, "ns", "pvc-vac")
		assert.NoError(t, err)
		assert.Equal(t, vacName, got)
	})
	t.Run("PVC without VAC", func(t *testing.T) {
		got, err := getPVCVolumeAttributesClassName(ctx, k8sClient, "ns", "pvc-no-vac")
		assert.NoError(t, err)
		assert.Equal(t, "", got)
	})
	t.Run("PVC not found", func(t *testing.T) {
		_, err := getPVCVolumeAttributesClassName(ctx, k8sClient, "ns", "missing")
		assert.Error(t, err)
	})
	t.Run("missing PVC name", func(t *testing.T) {
		_, err := getPVCVolumeAttributesClassName(ctx, k8sClient, "ns", "")
		assert.Error(t, err)
	})
	t.Run("nil client", func(t *testing.T) {
		_, err := getPVCVolumeAttributesClassName(ctx, nil, "ns", "pvc-vac")
		assert.Error(t, err)
	})
}

func TestGetPersistedQuotaOwner(t *testing.T) {
	ctx := context.Background()
	store, err := unittestcommon.InitFakeVolumeOperationRequestInterface()
	assert.NoError(t, err)
	assert.NoError(t, store.StoreRequestDetails(ctx, &cnsvolumeoperationrequest.VolumeOperationRequestDetails{
		Name: "pvc-vac-a",
		QuotaDetails: &cnsvolumeoperationrequest.QuotaDetails{
			StoragePolicyId:           "policy-a",
			VolumeAttributesClassName: "vac-a",
		},
	}))
	assert.NoError(t, store.StoreRequestDetails(ctx, &cnsvolumeoperationrequest.VolumeOperationRequestDetails{
		Name: "pvc-no-quota",
	}))

	t.Run("persisted owner differing from this request wins", func(t *testing.T) {
		policyID, vacName := getPersistedQuotaOwner(ctx, store, "pvc-vac-a", "policy-b", "vac-b")
		assert.Equal(t, "policy-a", policyID)
		assert.Equal(t, "vac-a", vacName)
	})
	t.Run("no quota details falls back to this request", func(t *testing.T) {
		policyID, vacName := getPersistedQuotaOwner(ctx, store, "pvc-no-quota", "policy-b", "vac-b")
		assert.Equal(t, "policy-b", policyID)
		assert.Equal(t, "vac-b", vacName)
	})
	t.Run("missing operation request falls back to this request", func(t *testing.T) {
		policyID, vacName := getPersistedQuotaOwner(ctx, store, "pvc-missing", "policy-b", "vac-b")
		assert.Equal(t, "policy-b", policyID)
		assert.Equal(t, "vac-b", vacName)
	})
	t.Run("nil store falls back to this request", func(t *testing.T) {
		policyID, vacName := getPersistedQuotaOwner(ctx, nil, "pvc-vac-a", "policy-b", "vac-b")
		assert.Equal(t, "policy-b", policyID)
		assert.Equal(t, "vac-b", vacName)
	})
}

// expandRequestWithMode builds a ControllerExpandVolumeRequest with a mount
// access type and the given access mode.
func expandRequestWithMode(volumeID string,
	mode csi.VolumeCapability_AccessMode_Mode) *csi.ControllerExpandVolumeRequest {
	return &csi.ControllerExpandVolumeRequest{
		VolumeId:      volumeID,
		CapacityRange: &csi.CapacityRange{RequiredBytes: 1 << 30},
		VolumeCapability: &csi.VolumeCapability{
			AccessMode: &csi.VolumeCapability_AccessMode{Mode: mode},
			AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		},
	}
}

// TestValidateControllerExpandVolumeRequestInWcp_LegacyFileVolume verifies that
// RWX/ROX legacy vSAN file service volumes are no longer rejected for expansion.
func TestValidateControllerExpandVolumeRequestInWcp_LegacyFileVolume(t *testing.T) {
	ctx := context.Background()
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	assert.NoError(t, err)
	commonco.ContainerOrchestratorUtility = orchestrator

	for _, mode := range []csi.VolumeCapability_AccessMode_Mode{
		csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
		csi.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER,
		csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
	} {
		assert.NoError(t, validateControllerExpandVolumeRequestInWcp(ctx,
			expandRequestWithMode("file:1234-abcd", mode), common.FileVolumeType, true), "mode=%s", mode)
	}

	// Required-parameter validation still applies.
	req := expandRequestWithMode("file:1234-abcd", csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)
	req.VolumeCapability = nil
	err = validateControllerExpandVolumeRequestInWcp(ctx, req, common.FileVolumeType, true)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

// TestValidateWCPControllerExpandVolumeRequest_LegacyFileSkipsOnlineCheck verifies
// that with online expansion disabled, a legacy RWX file volume skips the VM
// attach check (which would otherwise need a vCenter manager) and passes.
func TestValidateWCPControllerExpandVolumeRequest_LegacyFileSkipsOnlineCheck(t *testing.T) {
	ctx := context.Background()
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	assert.NoError(t, err)
	commonco.ContainerOrchestratorUtility = orchestrator

	req := expandRequestWithMode("file:1234-abcd", csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER)
	// A nil manager would panic if the online-expansion attach check were reached.
	assert.NoError(t, validateWCPControllerExpandVolumeRequest(ctx, req, nil, common.FileVolumeType, false, true))
}

// TestValidateControllerExpandVolumeRequestInWcp_VolumeTypes checks that RWX expansion
// validation is decided by the volume type resolved from the id, the capability and the
// LegacyVsanFileShareExpansion state: only legacy file ids are accepted, and only with the flag
// enabled; FVS ids and block ids carrying a file capability are rejected. A shared raw block
// request (RWX with a block access type) is a file capability only while shared disk is disabled.
func TestValidateControllerExpandVolumeRequestInWcp_VolumeTypes(t *testing.T) {
	ctx := context.Background()
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })

	rwx := csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER
	fvsID := common.FVSVolumeIDPrefix + "ns:fv"
	for _, sharedDisk := range []bool{false, true} {
		orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
		assert.NoError(t, err)
		if sharedDisk {
			assert.NoError(t, orchestrator.EnableFSS(ctx, common.SharedDiskFss))
		}
		commonco.ContainerOrchestratorUtility = orchestrator

		for _, tc := range []struct {
			name          string
			volumeID      string
			mode          csi.VolumeCapability_AccessMode_Mode
			rawBlock      bool
			legacyEnabled bool
			// wantErr is the expectation with shared disk disabled, wantErrSharedDisk with it enabled.
			wantErr           bool
			wantErrSharedDisk bool
			wantMsg           string
		}{
			{"legacy file RWX, flag on", "file:1234-abcd", rwx, false, true, false, false, ""},
			{"legacy file RWX, flag off", "file:1234-abcd", rwx, false, false, true, true,
				"only supported for block volume type"},
			{"FVS file RWX, flag on", fvsID, rwx, false, true, true, true, "only supported for block volume type"},
			{"FVS file RWX, flag off", fvsID, rwx, false, false, true, true, "only supported for block volume type"},
			{"block id with file capability, flag on", "1234-abcd", rwx, false, true, true, true,
				"file volume capability on block volume"},
			{"block id with file capability, flag off", "1234-abcd", rwx, false, false, true, true,
				"file volume capability on block volume"},
			{"block id with shared raw block capability, flag on", "1234-abcd", rwx, true, true, true, false,
				"file volume capability on block volume"},
			{"block id with shared raw block capability, flag off", "1234-abcd", rwx, true, false, true, false,
				"file volume capability on block volume"},
		} {
			req := expandRequestWithMode(tc.volumeID, tc.mode)
			if tc.rawBlock {
				req.VolumeCapability.AccessType = &csi.VolumeCapability_Block{
					Block: &csi.VolumeCapability_BlockVolume{}}
			}
			cnsVolumeType := common.GetCnsVolumeType(ctx, tc.volumeID)
			err := validateControllerExpandVolumeRequestInWcp(ctx, req, cnsVolumeType, tc.legacyEnabled)
			wantErr := tc.wantErr
			if sharedDisk {
				wantErr = tc.wantErrSharedDisk
			}
			if wantErr {
				assert.Equal(t, codes.Unimplemented, status.Code(err),
					"%s sharedDisk=%t", tc.name, sharedDisk)
				assert.ErrorContains(t, err, tc.wantMsg, "%s sharedDisk=%t", tc.name, sharedDisk)
			} else {
				assert.NoError(t, err, "%s sharedDisk=%t", tc.name, sharedDisk)
			}
		}
	}
}

// TestValidateWCPControllerExpandVolumeRequest_OnlineExpansionEnabled verifies
// that with online expansion enabled no attach check runs for legacy file volumes.
func TestValidateWCPControllerExpandVolumeRequest_OnlineExpansionEnabled(t *testing.T) {
	ctx := context.Background()
	original := commonco.ContainerOrchestratorUtility
	t.Cleanup(func() { commonco.ContainerOrchestratorUtility = original })
	orchestrator, err := unittestcommon.GetFakeContainerOrchestratorInterface(common.Kubernetes)
	assert.NoError(t, err)
	commonco.ContainerOrchestratorUtility = orchestrator

	for _, req := range []*csi.ControllerExpandVolumeRequest{
		expandRequestWithMode("file:1234-abcd", csi.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER),
	} {
		// A nil manager would panic if the attach check were reached.
		assert.NoError(t, validateWCPControllerExpandVolumeRequest(ctx, req, nil, common.FileVolumeType, true, true),
			req.VolumeId)
	}
}

// TestIsNodeExpansionRequired verifies that filesystem block volumes require node-side expansion,
// while raw block volumes and legacy file volumes never do.
func TestIsNodeExpansionRequired(t *testing.T) {
	mount := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
	}
	block := &csi.VolumeCapability{
		AccessType: &csi.VolumeCapability_Block{Block: &csi.VolumeCapability_BlockVolume{}},
	}
	assert.True(t, isNodeExpansionRequired(common.BlockVolumeType, mount), "block volume, mount capability")
	assert.False(t, isNodeExpansionRequired(common.BlockVolumeType, block), "block volume, raw block capability")
	assert.False(t, isNodeExpansionRequired(common.FileVolumeType, mount), "legacy file volume")
	assert.False(t, isNodeExpansionRequired(common.FileVolumeType, block), "file volume, block capability")
}
