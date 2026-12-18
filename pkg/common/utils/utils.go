/*
Copyright 2021 The Kubernetes Authors.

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

package utils

import (
	"context"
	"math"
	"strconv"
	"strings"

	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"google.golang.org/grpc/codes"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	cnsvolume "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// DefaultQuerySnapshotLimit constant is already present in pkg/csi/service/common/constants.go
	// However, using that constant creates an import cycle.
	// TODO: Refactor to move all the constants into a top level directory.
	DefaultQuerySnapshotLimit = int64(128)

	vmOperatorApiVersionPrefix = "vmoperator.vmware.com"
)

// ListVirtualMachines lists all the virtual machines
func ListVirtualMachines(ctx context.Context, vmOperatorClient client.Client,
	namespace string) (*vmoperatortypes.VirtualMachineList, error) {
	log := logger.GetLogger(ctx)
	vmList := &vmoperatortypes.VirtualMachineList{}
	err := vmOperatorClient.List(ctx, vmList, client.InNamespace(namespace))
	if err != nil {
		log.Error("failed listing virtual machines for v1alpha2: ", err)
		return nil, err
	}
	log.Infof("Successfully listed %d virtual machines in namespace %s",
		len(vmList.Items), namespace)
	return vmList, nil
}

// ListVirtualMachinesAllNamespaces lists all the virtual machines from all namespace
func ListVirtualMachinesAllNamespaces(ctx context.Context,
	vmOperatorClient client.Client) (*vmoperatortypes.VirtualMachineList, error) {
	log := logger.GetLogger(ctx)
	vmList := &vmoperatortypes.VirtualMachineList{}
	err := vmOperatorClient.List(ctx, vmList)
	if err != nil {
		log.Error("failed listing virtual machines for v1alpha2: ", err)
		return nil, err
	}
	log.Infof("Successfully listed %d virtual machines in all namespaces",
		len(vmList.Items))
	return vmList, nil
}

// QueryVolumeUtil helps to invoke query volume API based on the feature
// state set for using query async volume. If useQueryVolumeAsync is set to
// true, the function invokes CNS QueryVolumeAsync, otherwise it invokes
// synchronous QueryVolume API. The function also take volume manager instance,
// query filters, query selection as params. Returns queryResult when query
// volume succeeds, otherwise returns appropriate errors.
func QueryVolumeUtil(ctx context.Context, m cnsvolume.Manager, queryFilter cnstypes.CnsQueryFilter,
	querySelection *cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	log := logger.GetLogger(ctx)
	var queryAsyncNotSupported bool
	var queryResult *cnstypes.CnsQueryResult
	var err error

	if queryFilter.Cursor != nil {
		log.Debugf("Calling QueryVolumeAsync with queryFilter limit: %v and offset: %v "+
			"for ContainerClusterIds %v", queryFilter.Cursor.Limit,
			queryFilter.Cursor.Offset, queryFilter.ContainerClusterIds)
	}
	queryResult, err = m.QueryVolumeAsync(ctx, queryFilter, querySelection)
	if err != nil {
		if err.Error() == cnsvsphere.ErrNotSupported.Error() {
			log.Warn("QueryVolumeAsync is not supported. Invoking QueryVolume API")
			queryAsyncNotSupported = true
		} else { // Return for any other failures.
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to query volumes from CNS (QueryVolumeAsync) for container cluster IDs %v: %v",
				queryFilter.ContainerClusterIds, err.Error())
		}
	}

	if queryAsyncNotSupported {
		queryResult, err = m.QueryVolume(ctx, queryFilter)
		if err != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to query volumes from CNS (QueryVolume) for container cluster IDs %v: %v",
				queryFilter.ContainerClusterIds, err.Error())
		}
	}
	return queryResult, nil
}

// QuerySnapshotsUtil helps invoke CNS QuerySnapshot API. The method takes in a snapshotQueryFilter that represents
// the criteria to retrieve the snapshots. The maxEntries represents the max number of results that the caller of this
// method can handle.
func QuerySnapshotsUtil(ctx context.Context, m cnsvolume.Manager, snapshotQueryFilter cnstypes.CnsSnapshotQueryFilter,
	maxEntries int64) ([]cnstypes.CnsSnapshotQueryResultEntry, string, error) {
	log := logger.GetLogger(ctx)
	var allQuerySnapshotResults []cnstypes.CnsSnapshotQueryResultEntry
	var snapshotQuerySpec cnstypes.CnsSnapshotQuerySpec
	var batchSize int64
	maxIteration := int64(1)
	isMaxIterationSet := false
	if snapshotQueryFilter.SnapshotQuerySpecs == nil {
		log.Infof("Attempting to retrieve all the Snapshots available in the vCenter inventory.")
	} else {
		snapshotQuerySpec = snapshotQueryFilter.SnapshotQuerySpecs[0]
		log.Infof("Invoking QuerySnapshots with spec: %+v", snapshotQuerySpec)
	}
	// Check if cursor is specified, if not set a default cursor.
	if snapshotQueryFilter.Cursor == nil {
		// Setting the default limit(128) explicitly.
		snapshotQueryFilter = cnstypes.CnsSnapshotQueryFilter{
			Cursor: &cnstypes.CnsCursor{
				Offset: 0,
				Limit:  DefaultQuerySnapshotLimit,
			},
		}
		batchSize = DefaultQuerySnapshotLimit
	} else {
		batchSize = snapshotQueryFilter.Cursor.Limit
	}
	iteration := int64(1)
	for {
		if iteration > maxIteration {
			// Exceeds the max number of results that can be handled by callers.
			nextToken := strconv.FormatInt(snapshotQueryFilter.Cursor.Offset, 10)
			log.Infof("the number of results: %d approached max-entries: %d for "+
				"limit: %d in iteration: %d, returning with next-token: %s",
				len(allQuerySnapshotResults), maxEntries, batchSize, iteration, nextToken)
			return allQuerySnapshotResults, nextToken, nil
		}
		log.Infof("invoking QuerySnapshots in iteration: %d with offset: %d and limit: %d, current total "+
			"results: %d", iteration, snapshotQueryFilter.Cursor.Offset, snapshotQueryFilter.Cursor.Limit,
			len(allQuerySnapshotResults))
		snapshotQueryResult, err := m.QuerySnapshots(ctx, snapshotQueryFilter)
		if err != nil {
			log.Errorf("querySnapshots failed for snapshotQueryFilter: %v. Err=%+v", snapshotQueryFilter, err)
			return nil, "", err
		}
		if snapshotQueryResult == nil {
			log.Infof("Observed empty SnapshotQueryResult")
			break
		}
		if len(snapshotQueryResult.Entries) == 0 {
			log.Infof("QuerySnapshots retrieved no results for the spec: %+v", snapshotQuerySpec)
		}
		// Update the max iteration.
		// isMaxIterationSet ensures that the max iterations are set only once, this is to ensure that the number of
		// results are lower than the max entries supported by caller in a busy system which has increasing number
		// total records.
		if !isMaxIterationSet {
			if snapshotQueryResult.Cursor.TotalRecords < maxEntries {
				// If the total number of records is less than max entries supported by caller then
				// all results can be retrieved in a loop, when the results are returned no next-token is expected to be set.
				// Example:
				// maxEntries=200, totalRecords=150, batchSize=128
				// maxIteration=2
				// iteration-1: 128 results, iteration-2: 22 results
				// total results returned: 150
				// offset=0
				maxRecords := snapshotQueryResult.Cursor.TotalRecords
				numOfIterationsForAllResults := float64(maxRecords) / float64(batchSize)
				maxIteration = int64(math.Ceil(numOfIterationsForAllResults))
				log.Infof("setting max iteration to %d for total records count: %d", maxIteration, maxRecords)
			} else {
				// All results cannot be returned to caller, in this case the expectation is return as many results with a
				// nextToken.
				// Example:
				// maxEntries=150, totalRecords=200, batchSize=128
				// maxIteration=1
				// iteration-1: 128 results
				// total results returned: 128
				// offset= 1, callers are expected to call with new offset as next token.
				maxRecords := maxEntries
				numOfIterationsForAllResults := float64(maxRecords) / float64(batchSize)
				maxIteration = int64(math.Floor(numOfIterationsForAllResults))
				log.Infof("setting max iteration to %d for total records count: %d and max limit: %d",
					maxIteration, snapshotQueryResult.Cursor.TotalRecords, maxRecords)
			}
			isMaxIterationSet = true
		}

		allQuerySnapshotResults = append(allQuerySnapshotResults, snapshotQueryResult.Entries...)
		log.Infof("%d more snapshots to be queried",
			snapshotQueryResult.Cursor.TotalRecords-snapshotQueryResult.Cursor.Offset)
		if snapshotQueryResult.Cursor.Offset == snapshotQueryResult.Cursor.TotalRecords {
			log.Infof("QuerySnapshots retrieved all records (%d) for the SnapshotQuerySpec: %+v in %d iterations",
				snapshotQueryResult.Cursor.TotalRecords, snapshotQuerySpec, iteration)
			break
		}
		iteration++
		snapshotQueryFilter.Cursor = &snapshotQueryResult.Cursor
	}
	return allQuerySnapshotResults, "", nil
}

type CnsVolumeDetails struct {
	VolumeID     string
	DatastoreUrl string
	VolumeType   string
	SizeInMB     int64
}

// QueryVolumeDetailsUtil queries Capacity in MB and datastore URL for the source volume with expected volume type.
// Follows CNS guidelines: uses batching for large volume sets (>1000 volumes)
// The returned map is keyed by the lower-case volume ID; look an ID up with GetVolumeDetails.
func QueryVolumeDetailsUtil(ctx context.Context, m cnsvolume.Manager, volumeIds []cnstypes.CnsVolumeId) (
	map[string]*CnsVolumeDetails, error) {
	log := logger.GetLogger(ctx)
	volumeDetailsMap := make(map[string]*CnsVolumeDetails)

	// Select only the backing object details, volume type and datastore.
	querySelection := cnstypes.CnsQuerySelection{
		Names: []string{
			string(cnstypes.QuerySelectionNameTypeBackingObjectDetails),
			string(cnstypes.QuerySelectionNameTypeVolumeType),
			string(cnstypes.QuerySelectionNameTypeDataStoreUrl),
		},
	}

	var allQueryResults *cnstypes.CnsQueryResult
	var err error

	// Follow CNS guidelines: batch if more than 1000 volumes
	if len(volumeIds) <= 1000 {
		// Small set: single query
		queryFilter := cnstypes.CnsQueryFilter{
			VolumeIds: volumeIds,
		}
		log.Infof("Invoking QueryAllVolume for %d volumes with selection", len(volumeIds))
		allQueryResults, err = m.QueryAllVolume(ctx, queryFilter, querySelection)
	} else {
		// Large set: use batching pattern
		log.Infof("Large volume set (%d volumes), using CNS batching pattern", len(volumeIds))

		// Convert volume IDs to volume objects for batching function
		var volumes []cnstypes.CnsVolume
		for _, volID := range volumeIds {
			volumes = append(volumes, cnstypes.CnsVolume{VolumeId: volID})
		}

		allQueryResults, err = QueryVolumeDetailsBatched(ctx, m, volumes, querySelection)
	}

	if err != nil {
		log.Errorf("failed to retrieve the volume size and datastore, err: %+v", err)
		return volumeDetailsMap, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to retrieve the volume sizes from CNS: %+v", err)
	}
	log.Infof("Number of results from QueryVolumeDetailsUtil: %d", len(allQueryResults.Volumes))
	for _, res := range allQueryResults.Volumes {
		volumeId := res.VolumeId
		datastoreUrl := res.DatastoreUrl
		volumeCapacityInMB := res.BackingObjectDetails.GetCnsBackingObjectDetails().CapacityInMb
		volumeType := res.VolumeType
		log.Debugf("VOLUME: %s, TYPE: %s, DATASTORE: %s, CAPACITY: %d", volumeId, volumeType, datastoreUrl,
			volumeCapacityInMB)
		volumeDetails := &CnsVolumeDetails{
			VolumeID:     volumeId.Id,
			SizeInMB:     volumeCapacityInMB,
			DatastoreUrl: datastoreUrl,
			VolumeType:   volumeType,
		}
		volumeDetailsMap[strings.ToLower(volumeId.Id)] = volumeDetails
	}
	return volumeDetailsMap, nil
}

// GetVolumeDetails returns the entry for volumeID in a map returned by QueryVolumeDetailsUtil.
// CNS treats volume IDs as case insensitive and returns them in lower case, while an ID taken
// from a PV volumeHandle or a snapshot handle may be written in another case.
func GetVolumeDetails(volumeDetailsMap map[string]*CnsVolumeDetails, volumeID string) (*CnsVolumeDetails, bool) {
	details, ok := volumeDetailsMap[strings.ToLower(volumeID)]
	return details, ok
}

// LogoutAllvCenterSessions will logout all vCenter sessions and disconnect vCenter client
func LogoutAllvCenterSessions(ctx context.Context) {
	log := logger.GetLogger(ctx)
	log.Info("Logging out all vCenter sessions")
	virtualcentermanager := cnsvsphere.GetVirtualCenterManager(ctx)
	vCenters := virtualcentermanager.GetAllVirtualCenters()
	for _, vc := range vCenters {
		if vc.Client == nil {
			continue
		}
		log.Infof("Disconnecting vCenter client for host %s", vc.Config.Host)
		err := vc.Disconnect(ctx)
		if err != nil {
			log.Errorf("Error while disconnect vCenter client for host %s. Error: %+v", vc.Config.Host, err)
			continue
		}
		log.Infof("Disconnected vCenter client for host %s", vc.Config.Host)
	}
	log.Info("Successfully logged out vCenter sessions")
}

// QueryAllVolumesForCluster API returns QueryResult with all volumes for requested Cluster
// Following CNS guidelines: two-step pattern for large volume sets
func QueryAllVolumesForCluster(ctx context.Context, m cnsvolume.Manager, clusterID string,
	querySelection cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	log := logger.GetLogger(ctx)

	// Step 1: Get qualified volume IDs only (no detailed fields to avoid payload size limits)
	queryFilter := cnstypes.CnsQueryFilter{
		ContainerClusterIds: []string{clusterID},
	}
	// Use empty selection to get volume IDs only
	volumeIDsResult, err := m.QueryAllVolume(ctx, queryFilter, cnstypes.CnsQuerySelection{})
	if err != nil {
		return nil, logger.LogNewErrorCodef(log, codes.Internal,
			"failed to query volume IDs from CNS (QueryAllVolume) for cluster %q: %v", clusterID, err.Error())
	}

	if len(volumeIDsResult.Volumes) == 0 {
		log.Infof("No volumes found for cluster %s", clusterID)
		return volumeIDsResult, nil
	}

	log.Infof("Found %d volumes for cluster %s, retrieving details in batches",
		len(volumeIDsResult.Volumes), clusterID)

	// Step 2: Retrieve volume details in batches of up to 1,000 volume IDs
	return QueryVolumeDetailsBatched(ctx, m, volumeIDsResult.Volumes, querySelection)
}

// QueryVolumeDetailsBatched retrieves volume details in batches following CNS guidelines
func QueryVolumeDetailsBatched(ctx context.Context, m cnsvolume.Manager,
	volumes []cnstypes.CnsVolume, querySelection cnstypes.CnsQuerySelection) (*cnstypes.CnsQueryResult, error) {
	log := logger.GetLogger(ctx)

	const batchSize = 1000 // CNS enforced limit
	var allVolumes []cnstypes.CnsVolume

	// Extract volume IDs from the volumes
	var volumeIDs []cnstypes.CnsVolumeId
	for _, vol := range volumes {
		volumeIDs = append(volumeIDs, vol.VolumeId)
	}

	// Process in batches
	for i := 0; i < len(volumeIDs); i += batchSize {
		end := i + batchSize
		if end > len(volumeIDs) {
			end = len(volumeIDs)
		}

		batch := volumeIDs[i:end]
		log.Debugf("Querying batch %d-%d of %d volumes", i+1, end, len(volumeIDs))

		// Query this batch with only volume IDs filter (no other criteria)
		batchFilter := cnstypes.CnsQueryFilter{
			VolumeIds: batch,
		}

		batchResult, err := m.QueryAllVolume(ctx, batchFilter, querySelection)
		if err != nil {
			return nil, logger.LogNewErrorCodef(log, codes.Internal,
				"failed to query volumes %d-%d from CNS (QueryAllVolume): %v", i+1, end, err.Error())
		}

		allVolumes = append(allVolumes, batchResult.Volumes...)
	}

	return &cnstypes.CnsQueryResult{
		Volumes: allVolumes,
	}, nil
}

func GetVirtualMachine(ctx context.Context, vmKey types.NamespacedName,
	vmOperatorClient client.Client) (*vmoperatortypes.VirtualMachine, string, error) {
	log := logger.GetLogger(ctx)
	vm := &vmoperatortypes.VirtualMachine{}
	log.Infof("get machine with vm-operator api version v1alpha2 name: %s, namespace: %s",
		vmKey.Name, vmKey.Namespace)
	apiVersion := vmOperatorApiVersionPrefix + "/v1alpha2"
	err := vmOperatorClient.Get(ctx, vmKey, vm)
	if err != nil {
		log.Errorf("GetVirtualMachine: failed to get VirtualMachine "+
			"with name %s and namespace %s, error %v", vmKey.Name, vmKey.Namespace, err)
		return nil, apiVersion, err
	}
	log.Infof("successfully fetched the virtual machines with name %s and namespace %s",
		vmKey.Name, vmKey.Namespace)
	return vm, apiVersion, nil
}

func PatchVirtualMachine(ctx context.Context, vmOperatorClient client.Client,
	vm, old_vm *vmoperatortypes.VirtualMachine) error {
	log := logger.GetLogger(ctx)

	log.Infof("PatchVirtualMachine: patch virtualmachine name: %s", vm.Name)
	// try patch virtualmachine with latest api version
	vmPatch := client.MergeFromWithOptions(
		old_vm.DeepCopy(),
		client.MergeFromWithOptimisticLock{})
	err := vmOperatorClient.Patch(ctx, vm, vmPatch)
	if err != nil {
		log.Errorf("PatchVirtualMachine: error while patching virtualmachine name: %s, err %v",
			vm.Name, err)
		return err
	}
	log.Infof("PatchVirtualMachine: successfully patched the virtualmachine, name: %s", vm.Name)
	return nil
}
