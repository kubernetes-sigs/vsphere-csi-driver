package common

import (
	"context"
	"crypto/tls"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vmware/govmomi"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/find"
	"github.com/vmware/govmomi/object"
	pbmsim "github.com/vmware/govmomi/pbm/simulator"
	"github.com/vmware/govmomi/simulator"
	"github.com/vmware/govmomi/vim25/mo"
	"github.com/vmware/govmomi/vim25/types"
	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest"
)

// mockVolumeManager is a mock implementation of cnsvolume.Manager for testing.
type mockVolumeManager struct {
	createVolumeFunc func(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
		extraParams interface{}) (*cnsvolume.CnsVolumeInfo, string, error)
}

func (m *mockVolumeManager) UnregisterVolume(ctx context.Context, volumeID string,
	unregisterDisk bool) (string, error) {
	//TODO implement me
	return "", nil
}

func (m *mockVolumeManager) CreateVolume(ctx context.Context, spec *cnstypes.CnsVolumeCreateSpec,
	extraParams interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
	if m.createVolumeFunc != nil {
		return m.createVolumeFunc(ctx, spec, extraParams)
	}
	return nil, "", nil
}

// Implement all other required methods from cnsvolume.Manager interface
func (m *mockVolumeManager) AttachVolume(ctx context.Context, vm *vsphere.VirtualMachine, volumeID string,
	checkNVMeController bool) (string, string, error) {
	return "", "", nil
}
func (m *mockVolumeManager) DetachVolume(ctx context.Context, vm *vsphere.VirtualMachine,
	volumeID string) (string, error) {
	return "", nil
}
func (m *mockVolumeManager) DeleteVolume(ctx context.Context, volumeID string, deleteDisk bool) (string, error) {
	return "", nil
}
func (m *mockVolumeManager) UpdateVolumeMetadata(ctx context.Context,
	spec *cnstypes.CnsVolumeMetadataUpdateSpec) error {
	return nil
}
func (m *mockVolumeManager) UpdateVolumeCrypto(ctx context.Context, spec *cnstypes.CnsVolumeCryptoUpdateSpec) error {
	return nil
}
func (m *mockVolumeManager) QueryVolumeInfo(ctx context.Context,
	volumeIDList []cnstypes.CnsVolumeId) (*cnstypes.CnsQueryVolumeInfoResult, error) {
	return nil, nil
}
func (m *mockVolumeManager) QueryAllVolume(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
	querySelection cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	return nil, nil
}
func (m *mockVolumeManager) QueryVolumeAsync(ctx context.Context, queryFilter cnstypes.CnsQueryFilter,
	querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	return nil, nil
}
func (m *mockVolumeManager) QueryVolume(ctx context.Context,
	queryFilter cnstypes.CnsQueryFilter) (*cnstypes.CnsQueryResult, error) {
	return nil, nil
}
func (m *mockVolumeManager) RelocateVolume(ctx context.Context,
	relocateSpecList ...cnstypes.BaseCnsVolumeRelocateSpec) (*object.Task, error) {
	return nil, nil
}
func (m *mockVolumeManager) ExpandVolume(ctx context.Context, volumeID string, size int64,
	extraParams interface{}) (string, error) {
	return "", nil
}
func (m *mockVolumeManager) ResetManager(ctx context.Context, vcenter *vsphere.VirtualCenter) error {
	return nil
}
func (m *mockVolumeManager) QueryFCDAllocatedBlocks(ctx context.Context,
	volumeID, snapshotID string, startingOffset uint64) ([]cnsvolume.DiskArea, uint64, error) {
	return nil, 0, nil
}
func (m *mockVolumeManager) QueryFCDChangedBlocks(ctx context.Context,
	volumeID, targetSnapshotID, baseChangeID string, startingOffset uint64) (
	[]cnsvolume.DiskArea, uint64, error) {
	return nil, 0, nil
}
func (m *mockVolumeManager) ConfigureVolumeACLs(ctx context.Context, spec cnstypes.CnsVolumeACLConfigureSpec) error {
	return nil
}
func (m *mockVolumeManager) RegisterDisk(ctx context.Context, path string, name string) (string, error) {
	return "", nil
}
func (m *mockVolumeManager) RetrieveVStorageObject(ctx context.Context,
	volumeID string) (*types.VStorageObject, error) {
	return nil, nil
}
func (m *mockVolumeManager) ProtectVolumeFromVMDeletion(ctx context.Context, volumeID string) error {
	return nil
}

func (m *mockVolumeManager) UnprotectVolumeFromVMDeletion(ctx context.Context, volumeID string) error {
	return nil
}
func (m *mockVolumeManager) SetVolumeControlFlags(ctx context.Context, volumeID string, controlFlags []string) error {
	return nil
}
func (m *mockVolumeManager) ClearVolumeControlFlags(ctx context.Context, volumeID string, controlFlags []string) error {
	return nil
}
func (m *mockVolumeManager) CreateSnapshot(ctx context.Context, volumeID string, desc string,
	extraParams interface{}) (*cnsvolume.CnsSnapshotInfo, error) {
	return nil, nil
}
func (m *mockVolumeManager) DeleteSnapshot(ctx context.Context, volumeID string, snapshotID string,
	extraParams interface{}) (*cnsvolume.CnsSnapshotInfo, error) {
	return nil, nil
}
func (m *mockVolumeManager) QuerySnapshots(ctx context.Context,
	snapshotQueryFilter cnstypes.CnsSnapshotQueryFilter) (*cnstypes.CnsSnapshotQueryResult, error) {
	return nil, nil
}
func (m *mockVolumeManager) IsListViewReady() bool {
	return true
}
func (m *mockVolumeManager) SetListViewNotReady(ctx context.Context) {}
func (m *mockVolumeManager) GetOperationStore() cnsvolumeoperationrequest.VolumeOperationRequest {
	return nil
}
func (m *mockVolumeManager) MonitorCreateVolumeTask(ctx context.Context,
	volumeOperationDetails **cnsvolumeoperationrequest.VolumeOperationRequestDetails, task *object.Task,
	volNameFromInputSpec, clusterID string) (*cnsvolume.CnsVolumeInfo, string, error) {
	return nil, "", nil
}

func (m *mockVolumeManager) BatchAttachVolumes(ctx context.Context,
	vm *vsphere.VirtualMachine,
	volumeIDs []cnsvolume.BatchAttachRequest) ([]cnsvolume.BatchAttachResult, string, error) {
	return []cnsvolume.BatchAttachResult{}, "", nil
}

func (m *mockVolumeManager) SyncVolume(ctx context.Context,
	syncVolumeSpecs []cnstypes.CnsSyncVolumeSpec) (string, error) {
	return "", nil
}

func (m *mockVolumeManager) ReRegisterVolume(ctx context.Context, volumeID string) error {
	return nil
}

func TestQueryVolumeSnapshotsByVolumeIDWithQuerySnapshotsCnsVolumeNotFoundFault(t *testing.T) {
	// Skip test on ARM64 due to gomonkey limitations
	if runtime.GOARCH == "arm64" {
		t.Skip("Skipping test on ARM64 due to gomonkey function patching limitations")
	}
	volumeId := "dummy-id"
	patches := gomonkey.ApplyFunc(utils.QuerySnapshotsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ cnstypes.CnsSnapshotQueryFilter, _ int64) ([]cnstypes.CnsSnapshotQueryResultEntry, string, error) {
		resultEntry := cnstypes.CnsSnapshotQueryResultEntry{
			Snapshot: cnstypes.CnsSnapshot{},
			Error: &types.LocalizedMethodFault{
				Fault: &cnstypes.CnsVolumeNotFoundFault{
					CnsFault: cnstypes.CnsFault{},
					VolumeId: cnstypes.CnsVolumeId{
						Id: volumeId,
					},
				},
				LocalizedMessage: "volume not found",
			},
		}
		return []cnstypes.CnsSnapshotQueryResultEntry{resultEntry}, "", nil
	})
	defer patches.Reset()
	patches.ApplyFunc(utils.QueryVolumeDetailsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ []cnstypes.CnsVolumeId) (
		map[string]*utils.CnsVolumeDetails, error) {
		return make(map[string]*utils.CnsVolumeDetails), nil
	})
	results, _, err := QueryVolumeSnapshotsByVolumeID(context.TODO(), nil, volumeId, 100)
	assert.Equal(t, nil, err)
	assert.Equal(t, 0, len(results))
}

func TestQueryVolumeSnapshotsByVolumeIDWithQuerySnapshotsUnexpectedFault(t *testing.T) {
	// Skip test on ARM64 due to gomonkey limitations
	if runtime.GOARCH == "arm64" {
		t.Skip("Skipping test on ARM64 due to gomonkey function patching limitations")
	}
	volumeId := "dummy-id"
	patches := gomonkey.ApplyFunc(utils.QuerySnapshotsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ cnstypes.CnsSnapshotQueryFilter, _ int64) ([]cnstypes.CnsSnapshotQueryResultEntry, string, error) {
		resultEntry := cnstypes.CnsSnapshotQueryResultEntry{
			Snapshot: cnstypes.CnsSnapshot{},
			Error: &types.LocalizedMethodFault{
				Fault: &types.InvalidArgument{
					RuntimeFault:    types.RuntimeFault{},
					InvalidProperty: "unexpected",
				},
				LocalizedMessage: "unknown fault",
			},
		}
		return []cnstypes.CnsSnapshotQueryResultEntry{resultEntry}, "", nil
	})
	defer patches.Reset()
	patches.ApplyFunc(utils.QueryVolumeDetailsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ []cnstypes.CnsVolumeId) (
		map[string]*utils.CnsVolumeDetails, error) {
		return make(map[string]*utils.CnsVolumeDetails), nil
	})
	_, _, err := QueryVolumeSnapshotsByVolumeID(context.TODO(), nil, volumeId, 100)
	assert.Error(t, err)
}

func TestQueryVolumeSnapshotWithQuerySnapshotsCnsSnapshotNotFoundFault(t *testing.T) {
	// Skip test on ARM64 due to gomonkey limitations
	if runtime.GOARCH == "arm64" {
		t.Skip("Skipping test on ARM64 due to gomonkey function patching limitations")
	}
	volumeId := "dummy-id"
	snapId := "dummy-snap-id"
	patches := gomonkey.ApplyFunc(utils.QuerySnapshotsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ cnstypes.CnsSnapshotQueryFilter, _ int64) ([]cnstypes.CnsSnapshotQueryResultEntry, string, error) {
		resultEntry := cnstypes.CnsSnapshotQueryResultEntry{
			Snapshot: cnstypes.CnsSnapshot{},
			Error: &types.LocalizedMethodFault{
				Fault: &cnstypes.CnsSnapshotNotFoundFault{
					CnsFault: cnstypes.CnsFault{},
					VolumeId: cnstypes.CnsVolumeId{
						Id: volumeId,
					},
					SnapshotId: cnstypes.CnsSnapshotId{
						DynamicData: types.DynamicData{},
						Id:          snapId,
					},
				},
				LocalizedMessage: "volume snapshot not found",
			},
		}
		return []cnstypes.CnsSnapshotQueryResultEntry{resultEntry}, "", nil
	})
	defer patches.Reset()
	patches.ApplyFunc(utils.QueryVolumeDetailsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ []cnstypes.CnsVolumeId) (
		map[string]*utils.CnsVolumeDetails, error) {
		return make(map[string]*utils.CnsVolumeDetails), nil
	})
	_, err := QueryVolumeSnapshot(context.TODO(), nil, volumeId, snapId, 100)
	assert.Error(t, err)
}

func TestQueryVolumeSnapshotWithQuerySnapshotsUnexpectedFault(t *testing.T) {
	// Skip test on ARM64 due to gomonkey limitations
	if runtime.GOARCH == "arm64" {
		t.Skip("Skipping test on ARM64 due to gomonkey function patching limitations")
	}
	volumeId := "dummy-id"
	snapId := "dummy-snap-id"
	patches := gomonkey.ApplyFunc(utils.QuerySnapshotsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ cnstypes.CnsSnapshotQueryFilter, _ int64) ([]cnstypes.CnsSnapshotQueryResultEntry, string, error) {
		resultEntry := cnstypes.CnsSnapshotQueryResultEntry{
			Snapshot: cnstypes.CnsSnapshot{},
			Error: &types.LocalizedMethodFault{
				Fault: &types.InvalidArgument{
					RuntimeFault:    types.RuntimeFault{},
					InvalidProperty: "unexpected",
				},
				LocalizedMessage: "unknown fault",
			},
		}
		return []cnstypes.CnsSnapshotQueryResultEntry{resultEntry}, "", nil
	})
	defer patches.Reset()
	patches.ApplyFunc(utils.QueryVolumeDetailsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ []cnstypes.CnsVolumeId) (
		map[string]*utils.CnsVolumeDetails, error) {
		return make(map[string]*utils.CnsVolumeDetails), nil
	})
	_, err := QueryVolumeSnapshot(context.TODO(), nil, volumeId, snapId, 100)
	assert.Error(t, err)
}

func TestQueryAllVolumeSnapshotsWithQuerySnapshotsUnexpectedFault(t *testing.T) {
	// Skip test on ARM64 due to gomonkey limitations
	if runtime.GOARCH == "arm64" {
		t.Skip("Skipping test on ARM64 due to gomonkey function patching limitations")
	}
	patches := gomonkey.ApplyFunc(utils.QuerySnapshotsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ cnstypes.CnsSnapshotQueryFilter, _ int64) ([]cnstypes.CnsSnapshotQueryResultEntry, string, error) {
		resultEntry := cnstypes.CnsSnapshotQueryResultEntry{
			Snapshot: cnstypes.CnsSnapshot{},
			Error: &types.LocalizedMethodFault{
				Fault: &types.InvalidArgument{
					RuntimeFault:    types.RuntimeFault{},
					InvalidProperty: "unexpected",
				},
				LocalizedMessage: "unknown fault",
			},
		}
		return []cnstypes.CnsSnapshotQueryResultEntry{resultEntry}, "", nil
	})
	defer patches.Reset()
	patches.ApplyFunc(utils.QueryVolumeDetailsUtil, func(_ context.Context, _ cnsvolume.Manager,
		_ []cnstypes.CnsVolumeId) (
		map[string]*utils.CnsVolumeDetails, error) {
		return make(map[string]*utils.CnsVolumeDetails), nil
	})
	_, _, err := QueryAllVolumeSnapshots(context.TODO(), nil, "", 100)
	assert.Error(t, err)
}

// TestCreateBlockVolumeFromSnapshotTargetDatastore tests the CreateBlockVolumeUtil function
// to verify the datastore behavior based on the VolFromSnapshotOnTargetDs flag.
func TestCreateBlockVolumeFromSnapshotTargetDatastore(t *testing.T) {
	firstDatastoreMoRef := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-first"}
	secondDatastoreMoRef := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-second"}
	firstDatastoreURL := "ds:///vmfs/volumes/first-datastore/"

	testCases := []struct {
		name                      string
		volFromSnapshotOnTargetDs bool
		expectedDatastoreCount    int
		description               string
		validateFunc              func(t *testing.T, datastores []types.ManagedObjectReference)
	}{
		{
			name:                      "Feature disabled - should overwrite datastores",
			volFromSnapshotOnTargetDs: false,
			expectedDatastoreCount:    1,
			description: "When VolFromSnapshotOnTargetDs is false, datastores should be " +
				"overwritten with source datastore",
			validateFunc: func(t *testing.T, datastores []types.ManagedObjectReference) {
				assert.Equal(t, firstDatastoreMoRef, datastores[0], "Datastore should be the source datastore")
			},
		},
		{
			name:                      "Feature enabled - should preserve datastores",
			volFromSnapshotOnTargetDs: true,
			expectedDatastoreCount:    2,
			description:               "When VolFromSnapshotOnTargetDs is true, original datastores should be preserved",
			validateFunc: func(t *testing.T, datastores []types.ManagedObjectReference) {
				datastoreValues := make([]string, len(datastores))
				for i, ds := range datastores {
					datastoreValues[i] = ds.Value
				}
				assert.Contains(t, datastoreValues, firstDatastoreMoRef.Value, "First datastore should be preserved")
				assert.Contains(t, datastoreValues, secondDatastoreMoRef.Value, "Second datastore should be preserved")
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Mock getVCenterInternal to return a mock VirtualCenter
			originalGetVCenter := getVCenterInternal

			// Create a new vcsim instance for use against govmomi client
			model := simulator.VPX()
			defer model.Remove()
			err := model.Create()
			require.NoError(t, err, "failed to create virtual VC for govmomi client")

			// Create a vcsim server
			s := model.Service.NewServer()
			defer s.Close()

			// Create a new client
			client, err := govmomi.NewClient(context.Background(), s.URL, true)
			require.NoError(t, err, "failed to create new govmomi client")

			getVCenterInternal = func(_ context.Context, _ *Manager) (*vsphere.VirtualCenter, error) {
				return &vsphere.VirtualCenter{
					Config: &vsphere.VirtualCenterConfig{
						Host: commontypes.NewFQDN("test-vc"),
						// Deliberately different from the CnsConfig user below, so
						// the VSphereUser assertion shows which of the two the
						// create spec is built from. In a real deployment both come
						// from cfg.VirtualCenter[host].User and are equal.
						Username:        "vc-config-user",
						DatacenterPaths: []string{},
					},
					Client: client,
				}, nil
			}
			defer func() { getVCenterInternal = originalGetVCenter }()

			// Mock queryVolumeByIDInternal to return the first datastore URL
			originalQueryVolumeByID := queryVolumeByIDInternal
			queryVolumeByIDInternal = func(_ context.Context, _ cnsvolume.Manager, _ string,
				_ *cnstypes.CnsQuerySelection) (*cnstypes.CnsVolume, error) {
				return &cnstypes.CnsVolume{DatastoreUrl: firstDatastoreURL}, nil
			}
			defer func() { queryVolumeByIDInternal = originalQueryVolumeByID }()

			// Track the create spec passed to CreateVolume
			var capturedCreateSpec *cnstypes.CnsVolumeCreateSpec

			// Mock VolumeManager.CreateVolume to capture the create spec
			mockVolumeManager := &mockVolumeManager{
				createVolumeFunc: func(_ context.Context, spec *cnstypes.CnsVolumeCreateSpec,
					_ interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
					capturedCreateSpec = spec
					return &cnsvolume.CnsVolumeInfo{VolumeID: cnstypes.CnsVolumeId{Id: "test-volume-id"}}, "", nil
				},
			}

			// Create a test manager with minimal configuration
			manager := &Manager{
				VolumeManager: mockVolumeManager,
				CnsConfig:     &config.Config{},
			}
			manager.CnsConfig.Global.ClusterID = "test-cluster"
			manager.CnsConfig.VirtualCenter = map[commontypes.FQDN]*config.VirtualCenterConfig{
				commontypes.NewFQDN("test-vc"): {User: "test-user"},
			}

			// Create test datastore info objects
			firstDatastoreInfo := &vsphere.DatastoreInfo{
				Datastore: &vsphere.Datastore{Datastore: object.NewDatastore(nil, firstDatastoreMoRef)},
				Info:      &types.DatastoreInfo{Url: firstDatastoreURL},
			}
			secondDatastoreInfo := &vsphere.DatastoreInfo{
				Datastore: &vsphere.Datastore{Datastore: object.NewDatastore(nil, secondDatastoreMoRef)},
				Info:      &types.DatastoreInfo{Url: "ds:///vmfs/volumes/second-datastore/"},
			}

			// Create spec with snapshot
			spec := &CreateVolumeSpec{
				Name:                    "test-volume",
				CapacityMB:              1024,
				VolumeType:              BlockVolumeType,
				ContentSourceSnapshotID: "source-volume-id+snapshot-id",
				ScParams:                &StorageClassParams{},
			}

			// Create options with the test case flag setting
			opts := CreateBlockVolumeOptions{VolFromSnapshotOnTargetDs: tc.volFromSnapshotOnTargetDs}

			// Create shared datastores list
			sharedDatastores := []*vsphere.DatastoreInfo{firstDatastoreInfo, secondDatastoreInfo}

			// Call the actual CreateBlockVolumeUtil function
			// Note that the cluster flavor does not have a significance for this test
			// because it depends on the VolFromSnapshotOnTargetDs flag.
			_, _, err = CreateBlockVolumeUtil(context.Background(), cnstypes.CnsClusterFlavorWorkload,
				manager, spec, sharedDatastores, []string{}, opts, nil)

			// Verify no error occurred
			assert.NoError(t, err, "CreateBlockVolumeUtil should not return an error")

			// Verify the datastore behavior
			assert.NotNil(t, capturedCreateSpec, "Create spec should have been captured")
			assert.Len(t, capturedCreateSpec.Datastores, tc.expectedDatastoreCount, tc.description)

			// The recorded user comes from the VirtualCenter's own config, not
			// from CnsConfig.VirtualCenter[host].User.
			assert.Equal(t, "vc-config-user", capturedCreateSpec.Metadata.ContainerCluster.VSphereUser,
				"container cluster user should come from the vCenter config")

			// Run the test case specific validation
			tc.validateFunc(t, capturedCreateSpec.Datastores)
		})
	}
}

// TestResolveStoragePolicyID covers the storagepolicyid/storagepolicyname precedence rules
// from CNAS-12663, without touching vCenter for the ID-only and neither-set cases.
func TestResolveStoragePolicyID(t *testing.T) {
	testCases := []struct {
		name       string
		scParams   *StorageClassParams
		expectedID string
	}{
		{
			name:       "ID only",
			scParams:   &StorageClassParams{StoragePolicyID: "251bce41-cb24-41df-b46b-7c75aed3c4ee"},
			expectedID: "251bce41-cb24-41df-b46b-7c75aed3c4ee",
		},
		{
			name: "ID and name both set - ID wins, name is not resolved",
			scParams: &StorageClassParams{
				StoragePolicyID:   "251bce41-cb24-41df-b46b-7c75aed3c4ee",
				StoragePolicyName: "this-policy-name-does-not-exist-and-must-not-be-looked-up",
			},
			expectedID: "251bce41-cb24-41df-b46b-7c75aed3c4ee",
		},
		{
			name:       "neither set - WCP/guest shape",
			scParams:   &StorageClassParams{},
			expectedID: "",
		},
	}

	// A VirtualCenter with a nil Client: if ResolveStoragePolicyID ever tried a PBM
	// lookup for these cases, it would panic or error here, failing the test loudly
	// rather than silently doing an unwanted network call.
	vc := &vsphere.VirtualCenter{}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			id, err := ResolveStoragePolicyID(context.Background(), vc, tc.scParams)
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedID, id)
		})
	}
}

// TestCreateBlockVolumeUtilPreservesWCPPreResolvedStoragePolicyID is the regression test for
// the CNAS-12663 shared-code invariant: WCP calls CreateBlockVolumeUtil with an empty
// ScParams and a pre-resolved spec.StoragePolicyID set directly (see wcp/controller.go
// createBlockVolume/createFileVolume). ResolveStoragePolicyID must return "" for that empty
// ScParams, and CreateBlockVolumeUtil must leave spec.StoragePolicyID untouched in that case
// rather than overwriting it with the empty result. If this guard regresses, every
// supervisor volume would be silently provisioned with no storage policy.
//
// Because spec.StoragePolicyID is non-empty, this exercises CreateBlockVolumeUtil's real
// datastore/policy-compatibility check (isDataStoreCompatible -> PbmCheckCompatibility), so
// the test needs a fully connected vcsim VirtualCenter with the PBM SDK registered, not just
// a bare govmomi client.
func TestCreateBlockVolumeUtilPreservesWCPPreResolvedStoragePolicyID(t *testing.T) {
	const wcpPreResolvedPolicyID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

	ctx := context.Background()

	model := simulator.VPX()
	defer model.Remove()
	require.NoError(t, model.Create(), "failed to create virtual VC for govmomi client")
	model.Service.TLS = new(tls.Config)
	model.Service.RegisterSDK(pbmsim.New())

	s := model.Service.NewServer()
	defer s.Close()

	// VirtualCenter.Connect reads /etc/cloud/csi-vsphere.conf (or $VSPHERE_CSI_CONFIG) to
	// build a session user-agent string; point it at a minimal valid config so Connect
	// succeeds against vcsim.
	confPath := filepath.Join(t.TempDir(), "csi-vsphere.conf")
	require.NoError(t, os.WriteFile(confPath, []byte(
		"[Global]\ncluster-id = \"c\"\n\n"+
			"[VirtualCenter \""+s.URL.Hostname()+"\"]\nuser = \"user@vsphere.local\"\npassword = \"pass\"\n"+
			"datacenters = \"DC0\"\ninsecure-flag = \"true\"\n"), 0600))
	t.Setenv("VSPHERE_CSI_CONFIG", confPath)

	vc := &vsphere.VirtualCenter{
		Config: &vsphere.VirtualCenterConfig{
			Host:     commontypes.NewFQDN(s.URL.Hostname()),
			Port:     mustAtoi(t, s.URL.Port()),
			Insecure: true,
			Username: "user",
			Password: "pass", // simulator.DefaultLogin
		},
		ClientMutex: &sync.Mutex{},
	}
	require.NoError(t, vc.Connect(ctx), "initial connect to vcsim should succeed")

	// Any real datastore from the default VPX inventory: the PBM simulator's
	// PbmCheckCompatibility reports every known datastore as compatible, so which one we
	// pick is not load-bearing for this test.
	finder := find.NewFinder(vc.Client.Client, false)
	dc, err := finder.DefaultDatacenter(ctx)
	require.NoError(t, err, "failed to find a default datacenter in vcsim inventory")
	finder.SetDatacenter(dc)
	datastore, err := finder.DefaultDatastore(ctx)
	require.NoError(t, err, "failed to find a default datastore in vcsim inventory")
	var dsMo mo.Datastore
	require.NoError(t, datastore.Properties(ctx, datastore.Reference(), []string{"info"}, &dsMo))

	datastoreInfo := &vsphere.DatastoreInfo{
		Datastore: &vsphere.Datastore{Datastore: datastore},
		Info:      dsMo.Info.GetDatastoreInfo(),
	}

	originalGetVCenter := getVCenterInternal
	getVCenterInternal = func(_ context.Context, _ *Manager) (*vsphere.VirtualCenter, error) {
		return vc, nil
	}
	defer func() { getVCenterInternal = originalGetVCenter }()

	var capturedCreateSpec *cnstypes.CnsVolumeCreateSpec
	mockVolumeManager := &mockVolumeManager{
		createVolumeFunc: func(_ context.Context, spec *cnstypes.CnsVolumeCreateSpec,
			_ interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
			capturedCreateSpec = spec
			return &cnsvolume.CnsVolumeInfo{VolumeID: cnstypes.CnsVolumeId{Id: "test-volume-id"}}, "", nil
		},
	}

	manager := &Manager{
		VolumeManager: mockVolumeManager,
		CnsConfig:     &config.Config{},
	}
	manager.CnsConfig.Global.ClusterID = "test-cluster"
	manager.CnsConfig.VirtualCenter = map[commontypes.FQDN]*config.VirtualCenterConfig{
		vc.Config.Host: {User: "test-user"},
	}

	// Shape exactly as WCP's createBlockVolume constructs it: StoragePolicyID pre-resolved
	// by WCP, ScParams a bare empty struct (wcp/controller.go).
	spec := &CreateVolumeSpec{
		Name:            "test-volume",
		CapacityMB:      1024,
		VolumeType:      BlockVolumeType,
		StoragePolicyID: wcpPreResolvedPolicyID,
		ScParams:        &StorageClassParams{},
	}

	_, _, err = CreateBlockVolumeUtil(ctx, cnstypes.CnsClusterFlavorWorkload,
		manager, spec, []*vsphere.DatastoreInfo{datastoreInfo}, []string{}, CreateBlockVolumeOptions{}, nil)

	require.NoError(t, err, "CreateBlockVolumeUtil should not return an error")
	require.NotNil(t, capturedCreateSpec, "Create spec should have been captured")
	require.Len(t, capturedCreateSpec.Profile, 1, "expected exactly one storage policy profile on the create spec")
	profileSpec, ok := capturedCreateSpec.Profile[0].(*types.VirtualMachineDefinedProfileSpec)
	require.True(t, ok, "expected a VirtualMachineDefinedProfileSpec")
	assert.Equal(t, wcpPreResolvedPolicyID, profileSpec.ProfileId,
		"WCP's pre-resolved StoragePolicyID must survive CreateBlockVolumeUtil unchanged")
}

func mustAtoi(t *testing.T, s string) int {
	t.Helper()
	n, err := strconv.Atoi(s)
	require.NoError(t, err)
	return n
}

// TestCreateBlockVolumeLinkedCloneHostLocalUsesDatastoresNotHosts verifies that, for a host-local
// linked-clone-from-snapshot request, CreateBlockVolumeUtil populates CnsVolumeCreateSpec.Datastores
// (from the resolved source-volume datastore supplied via sharedDatastores) and does not set
// CnsVolumeCreateSpec.Hosts, even though spec.Hosts (the host-local candidate host set) is non-empty.
// CNS rejects a linked-clone create spec that sets `hosts` ("volumeCreateSpec only accepts datastores
// when creating linkedClone").
func TestCreateBlockVolumeLinkedCloneHostLocalUsesDatastoresNotHosts(t *testing.T) {
	datastoreMoRef := types.ManagedObjectReference{Type: "Datastore", Value: "datastore-hostlocal"}
	datastoreURL := "ds:///vmfs/volumes/hostlocal-datastore/"
	hostMoRef := types.ManagedObjectReference{Type: "HostSystem", Value: "host-1"}

	// Mock getVCenterInternal to return a mock VirtualCenter.
	originalGetVCenter := getVCenterInternal
	getVCenterInternal = func(_ context.Context, _ *Manager) (*vsphere.VirtualCenter, error) {
		return &vsphere.VirtualCenter{
			Config: &vsphere.VirtualCenterConfig{
				Host: commontypes.NewFQDN("test-vc"),
				// GetVirtualCenterConfig populates Username from
				// cfg.VirtualCenter[host].User, so a real VC for this host would
				// carry one. Without it CreateBlockVolumeUtil's
				// ConfiguredOrActiveUser has no configured user to read and falls
				// back to querying the live session, which this VC has no client
				// for. Deliberately different from the CnsConfig user below so the
				// VSphereUser assertion shows which of the two is used.
				Username:        "vc-config-user",
				DatacenterPaths: []string{},
			},
		}, nil
	}
	defer func() { getVCenterInternal = originalGetVCenter }()

	// Mock queryVolumeByIDInternal to return the datastore URL of the source volume.
	originalQueryVolumeByID := queryVolumeByIDInternal
	queryVolumeByIDInternal = func(_ context.Context, _ cnsvolume.Manager, _ string,
		_ *cnstypes.CnsQuerySelection) (*cnstypes.CnsVolume, error) {
		return &cnstypes.CnsVolume{DatastoreUrl: datastoreURL}, nil
	}
	defer func() { queryVolumeByIDInternal = originalQueryVolumeByID }()

	// Track the create spec passed to CreateVolume.
	var capturedCreateSpec *cnstypes.CnsVolumeCreateSpec
	mockVolumeManager := &mockVolumeManager{
		createVolumeFunc: func(_ context.Context, spec *cnstypes.CnsVolumeCreateSpec,
			_ interface{}) (*cnsvolume.CnsVolumeInfo, string, error) {
			capturedCreateSpec = spec
			return &cnsvolume.CnsVolumeInfo{VolumeID: cnstypes.CnsVolumeId{Id: "test-volume-id"}}, "", nil
		},
	}

	manager := &Manager{
		VolumeManager: mockVolumeManager,
		CnsConfig:     &config.Config{},
	}
	manager.CnsConfig.Global.ClusterID = "test-cluster"
	manager.CnsConfig.VirtualCenter = map[commontypes.FQDN]*config.VirtualCenterConfig{
		commontypes.NewFQDN("test-vc"): {User: "test-user"},
	}

	hostLocalDatastoreInfo := &vsphere.DatastoreInfo{
		Datastore: &vsphere.Datastore{Datastore: object.NewDatastore(nil, datastoreMoRef)},
		Info:      &types.DatastoreInfo{Url: datastoreURL},
	}

	// spec.Hosts mirrors what the WCP controller resolves for a host-local request; despite being
	// non-empty here, it must not end up on the create spec for a linked clone.
	spec := &CreateVolumeSpec{
		Name:                    "test-volume",
		CapacityMB:              1024,
		VolumeType:              BlockVolumeType,
		ContentSourceSnapshotID: "source-volume-id+snapshot-id",
		ScParams:                &StorageClassParams{},
		IsLinkedCloneRequest:    true,
		Hosts:                   []types.ManagedObjectReference{hostMoRef},
	}

	// sharedDatastores mirrors what getDatastoresForHostLocalLinkedClone resolves in the WCP
	// controller: the single host-local datastore of the source volume.
	sharedDatastores := []*vsphere.DatastoreInfo{hostLocalDatastoreInfo}

	_, _, err := CreateBlockVolumeUtil(context.Background(), cnstypes.CnsClusterFlavorWorkload,
		manager, spec, sharedDatastores, []string{}, CreateBlockVolumeOptions{},
		&cnsvolume.CreateVolumeExtraParams{IsMultipleClustersPerVsphereZoneEnabled: true})

	assert.NoError(t, err, "CreateBlockVolumeUtil should not return an error")
	assert.NotNil(t, capturedCreateSpec, "Create spec should have been captured")
	assert.Len(t, capturedCreateSpec.Datastores, 1, "Datastores should be set to the source volume's datastore")
	assert.Equal(t, datastoreMoRef, capturedCreateSpec.Datastores[0])
	assert.Empty(t, capturedCreateSpec.Hosts, "Hosts must not be set on a linked clone create spec")
	// The recorded user comes from the VirtualCenter's own config, not from
	// CnsConfig.VirtualCenter[host].User.
	assert.Equal(t, "vc-config-user", capturedCreateSpec.Metadata.ContainerCluster.VSphereUser,
		"container cluster user should come from the vCenter config")
	snapshotVolumeSource, ok := capturedCreateSpec.VolumeSource.(*cnstypes.CnsSnapshotVolumeSource)
	assert.True(t, ok, "VolumeSource should be a CnsSnapshotVolumeSource")
	assert.True(t, snapshotVolumeSource.LinkedClone, "LinkedClone should be true")
}

// fakeQueryVolumeManager is a cnsvolume.Manager whose QueryAllVolume returns a canned result.
// Any other Manager method panics, so tests fail loudly if the code under test calls one.
type fakeQueryVolumeManager struct {
	cnsvolume.Manager
	result *cnstypes.CnsQueryResult
	err    error
}

func (f *fakeQueryVolumeManager) QueryAllVolume(_ context.Context, _ cnstypes.CnsQueryFilter,
	_ cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	return f.result, f.err
}

func TestShouldQueryVolumeBeforeExpand(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name               string
		volumeID           string
		isvSphere8AndAbove bool
		want               bool
	}{
		{"block volume, vSphere below 8", "1234-abcd", false, true},
		{"block volume, vSphere 8 and above", "1234-abcd", true, false},
		{"file volume, vSphere below 8", "file:1234-abcd", false, true},
		{"file volume, vSphere 8 and above", "file:1234-abcd", true, true},
		{"FVS handle, vSphere below 8", "fv:ns:name", false, true},
		{"FVS handle, vSphere 8 and above", "fv:ns:name", true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, shouldQueryVolumeBeforeExpand(ctx, tt.volumeID, tt.isvSphere8AndAbove))
		})
	}
}

// recordingExpandManager records the ExpandVolume calls it receives.
type recordingExpandManager struct {
	cnsvolume.Manager
	calls []*cnsvolume.ExpandVolumeExtraParams
	err   error
}

func (m *recordingExpandManager) ExpandVolume(_ context.Context, _ string, _ int64,
	extraParams interface{}) (string, error) {
	params, _ := extraParams.(*cnsvolume.ExpandVolumeExtraParams)
	m.calls = append(m.calls, params)
	return "", m.err
}

// TestReconcileNoopExpand verifies that only a legacy file share asks the volume manager to reconcile its
// stored operation, that the caller's params are not modified, and that a failure does not propagate.
func TestReconcileNoopExpand(t *testing.T) {
	ctx := context.Background()

	t.Run("file share without params", func(t *testing.T) {
		m := &recordingExpandManager{}
		reconcileNoopExpand(ctx, m, "file:1234-abcd", 2048, nil)
		require.Len(t, m.calls, 1)
		assert.True(t, m.calls[0].AlreadyAtRequestedSize)
	})
	t.Run("file share keeps the caller's params and does not modify them", func(t *testing.T) {
		m := &recordingExpandManager{}
		caller := &cnsvolume.ExpandVolumeExtraParams{Namespace: "ns", StoragePolicyID: "policy"}
		reconcileNoopExpand(ctx, m, "file:1234-abcd", 2048, caller)
		require.Len(t, m.calls, 1)
		assert.True(t, m.calls[0].AlreadyAtRequestedSize)
		assert.Equal(t, "ns", m.calls[0].Namespace)
		assert.Equal(t, "policy", m.calls[0].StoragePolicyID)
		assert.False(t, caller.AlreadyAtRequestedSize, "the caller's params must not be modified")
	})
	t.Run("block volume and FVS handle are not reconciled", func(t *testing.T) {
		m := &recordingExpandManager{}
		reconcileNoopExpand(ctx, m, "1234-abcd", 2048, nil)
		reconcileNoopExpand(ctx, m, "fv:ns:name", 2048, nil)
		assert.Empty(t, m.calls)
	})
	t.Run("a manager error does not propagate", func(t *testing.T) {
		m := &recordingExpandManager{err: assert.AnError}
		assert.NotPanics(t, func() { reconcileNoopExpand(ctx, m, "file:1234-abcd", 2048, nil) })
		assert.Len(t, m.calls, 1)
	})
}

// TestCapacityAfterNoopExpand verifies that only a legacy file share reports the capacity CNS already
// holds when the share is larger than the request. Block volumes and FVS handles keep the requested size.
func TestCapacityAfterNoopExpand(t *testing.T) {
	for _, tt := range []struct {
		name        string
		volumeID    string
		requestedMb int64
		currentMb   int64
		want        int64
	}{
		{"file share larger than requested", "file:1234-abcd", 25 * 1024, 30 * 1024, 30 * 1024},
		{"file share same as requested", "file:1234-abcd", 25 * 1024, 25 * 1024, 25 * 1024},
		{"block volume larger than requested", "1234-abcd", 25 * 1024, 30 * 1024, 25 * 1024},
		{"FVS handle larger than requested", "fv:ns:name", 25 * 1024, 30 * 1024, 25 * 1024},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, capacityAfterNoopExpand(tt.volumeID, tt.requestedMb, tt.currentMb))
		})
	}
}

// TestIsExpansionRequiredFileVolume verifies that for a file volume an expand to the current or a
// smaller size is reported as not required, so ExpandVolumeUtil does not send CNS a request that
// CNS would reject.
func TestIsExpansionRequiredFileVolume(t *testing.T) {
	ctx := context.Background()
	const currentMb = int64(1024)
	fileVolume := &fakeQueryVolumeManager{result: &cnstypes.CnsQueryResult{
		Volumes: []cnstypes.CnsVolume{{
			BackingObjectDetails: &cnstypes.CnsVsanFileShareBackingDetails{
				CnsFileBackingDetails: cnstypes.CnsFileBackingDetails{
					CnsBackingObjectDetails: cnstypes.CnsBackingObjectDetails{CapacityInMb: currentMb},
				},
			},
		}},
	}}

	for _, tt := range []struct {
		name        string
		requestedMb int64
		want        bool
	}{
		{"larger than current", 2048, true},
		{"same as current", currentMb, false},
		{"smaller than current", 512, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, current, err := isExpansionRequired(ctx, "file:1234-abcd", tt.requestedMb, fileVolume)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, currentMb, current)
		})
	}

	t.Run("query error", func(t *testing.T) {
		_, _, err := isExpansionRequired(ctx, "file:1234-abcd", 2048,
			&fakeQueryVolumeManager{err: assert.AnError})
		assert.ErrorIs(t, err, assert.AnError)
	})
	t.Run("volume not found", func(t *testing.T) {
		_, _, err := isExpansionRequired(ctx, "file:1234-abcd", 2048,
			&fakeQueryVolumeManager{result: &cnstypes.CnsQueryResult{}})
		assert.Error(t, err)
	})
}
