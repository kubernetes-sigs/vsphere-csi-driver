package vsphere

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/vmware/govmomi/cns"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"github.com/vmware/govmomi/vim25/soap"
	"github.com/vmware/govmomi/vim25/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	commontypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	vsanDType                = "vsanD"
	cnsMgrDatastoreSuspended = "cns.vmware.com/datastoreSuspended"
	// VSphere70u3Version is a 3 digit value to indicate the minimum vSphere
	// version to use query volume async API.
	VSphere70u3Version int = 703
	// VSphere80u3Version is a 3 digit value to indicate the minimum vSphere
	// version to ensure calling supported 8.0u3 APIs
	VSphere80u3Version int = 803
	// VSphere90VersionInt is a 3 digit value to indicate the minimum vSphere
	// version on which CNS extend of a vSAN file share (file:<uuid>) is confirmed to work
	VSphere90VersionInt = 900
	// VSphere91VersionInt is a 3 digit value to indicate the minimum vSphere
	// version to ensure calling supported 9.1.0 APIs
	VSphere91VersionInt = 910
)

var (
	// ErrNotSupported represents not supported error.
	ErrNotSupported = errors.New("not supported")
)

// IsNotFoundError checks if err is the NotFound fault.
func IsNotFoundError(err error) bool {
	isNotFoundError := false
	if soap.IsSoapFault(err) {
		_, isNotFoundError = soap.ToSoapFault(err).VimFault().(types.NotFound)
	}
	return isNotFoundError
}

// IsAlreadyExists checks if err is the AlreadyExists fault.
// If the error is AlreadyExists fault, the method returns true along with the
// name of the managed object. Otherwise, returns false.
func IsAlreadyExists(err error) (bool, string) {
	isAlreadyExistsError := false
	objectName := ""
	if soap.IsSoapFault(err) {
		_, isAlreadyExistsError = soap.ToSoapFault(err).VimFault().(types.AlreadyExists)
		if isAlreadyExistsError {
			objectName = soap.ToSoapFault(err).VimFault().(types.AlreadyExists).Name
		}
	}
	return isAlreadyExistsError, objectName
}

// IsManagedObjectNotFound checks if err is the ManagedObjectNotFound fault.
// Returns true, if 'err' is a MnagedObjectNotFound fault for the intended
// 'moRef' object. Otherwise, return false.
func IsManagedObjectNotFound(err error, moRef types.ManagedObjectReference) bool {
	if soap.IsSoapFault(err) {
		fault, isNotFoundError := soap.ToSoapFault(err).VimFault().(types.ManagedObjectNotFound)
		return isNotFoundError && fault.Obj.Type == moRef.Type && fault.Obj.Value == moRef.Value
	}
	return false
}

func IsInvalidArgumentError(err error) bool {
	isInvalidArgumentError := false
	if soap.IsVimFault(err) {
		_, isInvalidArgumentError = soap.ToVimFault(err).(*types.InvalidArgument)
	}
	return isInvalidArgumentError
}

func IsVimFaultNotFoundError(err error) bool {
	isNotFoundError := false
	if soap.IsVimFault(err) {
		_, isNotFoundError = soap.ToVimFault(err).(*types.NotFound)
	}
	return isNotFoundError
}

// IsCnsSnapshotCreatedFaultError checks if err is the CnsSnapshotCreatedFault fault returned by
// CNS CreateSnapshots API. This fault is returned by CNS in case snapshot creation is successful,
// but post-processing failed (like update db failed).
func IsCnsSnapshotCreatedFaultError(err error) bool {
	isCnsSnapshotCreatedFaultError := false
	if soap.IsVimFault(err) {
		_, isCnsSnapshotCreatedFaultError = soap.ToVimFault(err).(*cnstypes.CnsSnapshotCreatedFault)
	}
	return isCnsSnapshotCreatedFaultError
}

// IsCnsSnapshotNotFoundError checks if err is the CnsSnapshotNotFoundFault fault returned by CNS QuerySnapshots API
func IsCnsSnapshotNotFoundError(err error) bool {
	isCnsSnapshotNotFoundError := false
	if soap.IsVimFault(err) {
		_, isCnsSnapshotNotFoundError = soap.ToVimFault(err).(*cnstypes.CnsSnapshotNotFoundFault)
	}
	return isCnsSnapshotNotFoundError
}

// GetCnsKubernetesEntityMetaData creates a CnsKubernetesEntityMetadataObject
// object from given parameters.
func GetCnsKubernetesEntityMetaData(entityName string, labels map[string]string,
	deleteFlag bool, entityType string, namespace string, clusterID string,
	referredEntity []cnstypes.CnsKubernetesEntityReference) *cnstypes.CnsKubernetesEntityMetadata {
	// Create new metadata spec.
	var newLabels []types.KeyValue
	for labelKey, labelVal := range labels {
		newLabels = append(newLabels, types.KeyValue{
			Key:   labelKey,
			Value: labelVal,
		})
	}

	entityMetadata := &cnstypes.CnsKubernetesEntityMetadata{}
	entityMetadata.EntityName = entityName
	entityMetadata.Delete = deleteFlag
	if labels != nil {
		entityMetadata.Labels = newLabels
	}
	entityMetadata.EntityType = entityType
	entityMetadata.Namespace = namespace
	entityMetadata.ClusterID = clusterID
	entityMetadata.ReferredEntity = referredEntity
	return entityMetadata
}

// GetContainerCluster creates ContainerCluster object from given parameters.
func GetContainerCluster(clusterid string, username string, clusterflavor cnstypes.CnsClusterFlavor,
	clusterdistribution string) cnstypes.CnsContainerCluster {
	return cnstypes.CnsContainerCluster{
		ClusterType:         string(cnstypes.CnsClusterTypeKubernetes),
		ClusterId:           clusterid,
		VSphereUser:         username,
		ClusterFlavor:       string(clusterflavor),
		ClusterDistribution: clusterdistribution,
	}
}

// CreateCnsKuberenetesEntityReference returns an EntityReference object to
// which the given entity refers to.
func CreateCnsKuberenetesEntityReference(entityType string, entityName string,
	namespace string, clusterid string) cnstypes.CnsKubernetesEntityReference {
	return cnstypes.CnsKubernetesEntityReference{
		EntityType: entityType,
		EntityName: entityName,
		Namespace:  namespace,
		ClusterID:  clusterid,
	}
}

// parseDatacenterEntries splits the comma separated datacenters config value into
// inventory paths or MoRef values. Whitespace is trimmed, and the "Datacenter:" type
// prefix is stripped from MoRef entries (e.g. "Datacenter:datacenter-3" becomes
// "datacenter-3"), because callers such as the WCP controller use the entry directly
// as the value of a ManagedObjectReference.
func parseDatacenterEntries(datacenters string) []string {
	entries := strings.Split(datacenters, ",")
	for idx := range entries {
		entries[idx] = strings.TrimPrefix(strings.TrimSpace(entries[idx]), "Datacenter:")
	}
	return entries
}

// GetCurrentVirtualCenterInstance returns the VirtualCenter instance that is registered, at the time of the
// call, for the vCenter that configInfo names.
//
// A reconnecting configuration reload replaces that instance and logs the previous one out. A component that
// outlives a reload must therefore call this on each use, and must not keep the instance it got at start:
// connecting the kept instance would log in again on an instance that nothing tracks, and nothing would ever
// log that session out. Do not hold on to the result across calls.
func GetCurrentVirtualCenterInstance(ctx context.Context,
	configInfo *config.ConfigurationInfo) (*VirtualCenter, error) {
	vcconfig, err := GetVirtualCenterConfig(ctx, configInfo.GetCfg())
	if err != nil {
		return nil, err
	}
	return GetVirtualCenterInstanceForVCenterConfig(ctx, vcconfig, false)
}

// GetVirtualCenterConfig returns VirtualCenterConfig Object created using
// vSphere Configuration specified in the argument.
func GetVirtualCenterConfig(ctx context.Context, cfg *config.Config) (*VirtualCenterConfig, error) {
	log := logger.GetLogger(ctx)
	host, vcConfigEntry, err := getFirstVirtualCenter(cfg)
	if err != nil {
		return nil, err
	}

	port, err := strconv.Atoi(vcConfigEntry.VCenterPort)
	if err != nil {
		return nil, err
	}

	var targetvSANClustersForFile []string
	if strings.TrimSpace(vcConfigEntry.TargetvSANFileShareClusters) != "" {
		targetvSANClustersForFile = strings.Split(vcConfigEntry.TargetvSANFileShareClusters, ",")
	}

	vcCAFile := cfg.Global.CAFile
	// Thumbprints are compared uppercase (govmomi's soap.ThumbprintSHA1/256 always
	// generate uppercase hex), so normalize here as GetVirtualCenterConfigs does.
	vcThumbprint := strings.ToUpper(cfg.Global.Thumbprint)

	vcConfig := &VirtualCenterConfig{
		Host:                        host,
		Port:                        port,
		CAFile:                      vcCAFile,
		Thumbprint:                  vcThumbprint,
		Username:                    vcConfigEntry.User,
		Password:                    vcConfigEntry.Password,
		Insecure:                    vcConfigEntry.InsecureFlag,
		TargetvSANFileShareClusters: targetvSANClustersForFile,
		QueryLimit:                  cfg.Global.QueryLimit,
		ListVolumeThreshold:         cfg.Global.ListVolumeThreshold,
		MigrationDataStoreURL:       vcConfigEntry.MigrationDataStoreURL,
		FileVolumeActivated:         vcConfigEntry.FileVolumeActivated,
		VCSessionManagerURL:         vcConfigEntry.VCSessionManagerURL,
		VCSessionManagerToken:       vcConfigEntry.VCSessionManagerToken,
	}

	if vcConfig.VCSessionManagerURL != "" {
		log.Infof("Using Shared Session Manager: %s", vcConfig.VCSessionManagerURL)
	}

	log.Debugf("Setting the queryLimit = %v, ListVolumeThreshold = %v", vcConfig.QueryLimit, vcConfig.ListVolumeThreshold)
	if strings.TrimSpace(vcConfigEntry.Datacenters) != "" {
		vcConfig.DatacenterPaths = parseDatacenterEntries(vcConfigEntry.Datacenters)
	}

	return vcConfig, nil
}

// GetVirtualCenterConfigs returns VirtualCenterConfig Objects created using
// vSphere Configuration specified in the argument.
func GetVirtualCenterConfigs(ctx context.Context, cfg *config.Config) ([]*VirtualCenterConfig, error) {
	log := logger.GetLogger(ctx)
	if len(cfg.VirtualCenter) == 0 {
		return nil, errors.New("no vCenter hosts were found in the vSphere config")
	}
	VirtualCenterConfigs := make([]*VirtualCenterConfig, 0, len(cfg.VirtualCenter))
	for host, vcConfigEntry := range cfg.VirtualCenter {
		port, err := strconv.Atoi(vcConfigEntry.VCenterPort)
		if err != nil {
			return nil, err
		}

		var targetvSANClustersForFile []string
		if strings.TrimSpace(vcConfigEntry.TargetvSANFileShareClusters) != "" {
			targetvSANClustersForFile = strings.Split(vcConfigEntry.TargetvSANFileShareClusters, ",")
		}

		vcConfig := &VirtualCenterConfig{
			Host:                        host,
			Port:                        port,
			CAFile:                      vcConfigEntry.CAFile,
			Thumbprint:                  strings.ToUpper(vcConfigEntry.Thumbprint),
			Username:                    vcConfigEntry.User,
			Password:                    vcConfigEntry.Password,
			Insecure:                    vcConfigEntry.InsecureFlag,
			TargetvSANFileShareClusters: targetvSANClustersForFile,
			QueryLimit:                  cfg.Global.QueryLimit,
			ListVolumeThreshold:         cfg.Global.ListVolumeThreshold,
			FileVolumeActivated:         vcConfigEntry.FileVolumeActivated,
			VCSessionManagerURL:         vcConfigEntry.VCSessionManagerURL,
			VCSessionManagerToken:       vcConfigEntry.VCSessionManagerToken,
		}
		if vcConfig.CAFile == "" {
			vcConfig.CAFile = cfg.Global.CAFile
		}
		if vcConfig.Thumbprint == "" {
			// Thumbprints are compared uppercase (govmomi's soap.ThumbprintSHA1/256
			// always generate uppercase hex), so normalize this fallback too.
			vcConfig.Thumbprint = strings.ToUpper(cfg.Global.Thumbprint)
		}
		log.Debugf("Setting the queryLimit = %v, ListVolumeThreshold = %v", vcConfig.QueryLimit, vcConfig.ListVolumeThreshold)
		if strings.TrimSpace(vcConfigEntry.Datacenters) != "" {
			vcConfig.DatacenterPaths = parseDatacenterEntries(vcConfigEntry.Datacenters)
		}
		VirtualCenterConfigs = append(VirtualCenterConfigs, vcConfig)
	}
	return VirtualCenterConfigs, nil
}

// getFirstVirtualCenter returns an arbitrary vCenter entry from VSphereConfig.
// Used only for single-vCenter deployments, where exactly one entry exists.
func getFirstVirtualCenter(cfg *config.Config) (commontypes.FQDN, *config.VirtualCenterConfig, error) {
	for host, vcConfigEntry := range cfg.VirtualCenter {
		return host, vcConfigEntry, nil
	}
	return commontypes.FQDN{}, nil, errors.New("no vCenter hosts were found in the vSphere config")
}

// GetLabelsMapFromKeyValue creates a  map object from given parameter.
func GetLabelsMapFromKeyValue(labels []types.KeyValue) map[string]string {
	labelsMap := make(map[string]string)
	for _, label := range labels {
		labelsMap[label.Key] = label.Value
	}
	return labelsMap
}

// CompareKubernetesMetadata compares the whole CnsKubernetesEntityMetadata
// from two given parameters.
func CompareKubernetesMetadata(ctx context.Context, k8sMetaData *cnstypes.CnsKubernetesEntityMetadata,
	cnsMetaData *cnstypes.CnsKubernetesEntityMetadata) bool {
	log := logger.GetLogger(ctx)
	log.Debugw("CompareKubernetesMetadata called", "k8sMetaData", k8sMetaData, "cnsMetaData", cnsMetaData)
	if (k8sMetaData.EntityName != cnsMetaData.EntityName) || (k8sMetaData.Delete != cnsMetaData.Delete) ||
		(k8sMetaData.Namespace != cnsMetaData.Namespace) {
		return false
	}
	k8sLabels := GetLabelsMapFromKeyValue(k8sMetaData.Labels)
	cnsLabels := GetLabelsMapFromKeyValue(cnsMetaData.Labels)
	labelsMatch := reflect.DeepEqual(k8sLabels, cnsLabels)
	log.Debugw("CompareKubernetesMetadata labels comparison", "labelsMatch", labelsMatch,
		"k8sLabels", k8sLabels, "cnsLabels", cnsLabels)
	return labelsMatch
}

// ErrNoCandidateDatastores is returned by GetCandidateDatastoresInCluster when vCenter answered and the cluster
// has no hosts, or no datastore accessible from them. It is an answer about the cluster, unlike a failure to read it.
var ErrNoCandidateDatastores = errors.New("no candidate datastores were found")

// GetCandidateDatastoresInClusters gets the shared datastores and vSAN-direct
// managed datastores of given VC clusters from GetCandidateDatastoresInCluster and
// returns a map of clusterID -> array of datastores.
//
// A cluster that has no candidate datastores is logged and left out of the map. Any other failure to read a
// cluster is returned, joined across clusters, together with the map of the clusters that could be read. Callers
// must not treat the map as complete when the error is set: a cluster that is missing because it could not be read,
// for example after a reload replaced the instance and logged out the session in use (ErrVirtualCenterReplaced,
// NotAuthenticated), would make a caller that deletes what it did not find delete the StoragePools of that cluster.
func GetCandidateDatastoresInClusters(ctx context.Context, vc *VirtualCenter, clusterIDs []string,
	includevSANDirectDatastores bool) (map[string][]*DatastoreInfo, error) {
	log := logger.GetLogger(ctx)

	clusterIDToDSs := make(map[string][]*DatastoreInfo)
	var readErrs []error
	for _, clusterID := range clusterIDs {
		sharedDSs, vsanDirectDSs, err := GetCandidateDatastoresInCluster(ctx, vc, clusterID, includevSANDirectDatastores)
		if err != nil {
			if !errors.Is(err, ErrNoCandidateDatastores) {
				log.Errorf("Getting datastores for the cluster %s failed - err: %v", clusterID, err)
				readErrs = append(readErrs, fmt.Errorf("failed to read the datastores of the cluster %s: %w",
					clusterID, err))
				continue
			}
			log.Warnf("Getting datastores for the cluster %s failed - err: %s", clusterID, err)
			continue
		}

		clusterIDToDSs[clusterID] = append(sharedDSs, vsanDirectDSs...)
	}

	return clusterIDToDSs, errors.Join(readErrs...)
}

// GetCandidateDatastoresInCluster gets the shared datastores and vSAN-direct
// managed datastores of given VC cluster.
// The 1st output parameter will be shared datastores.
// The 2nd output parameter will be vSAN-direct managed datastores.
// NOTE: The second output will be an empty list if `includevSANDirectDatastores` is set to false.
func GetCandidateDatastoresInCluster(ctx context.Context, vc *VirtualCenter, clusterID string,
	includevSANDirectDatastores bool) ([]*DatastoreInfo, []*DatastoreInfo, error) {
	log := logger.GetLogger(ctx)

	// Find datastores shared across all hosts in given cluster.
	hosts, err := vc.GetHostsByCluster(ctx, clusterID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get hosts from VC. Err: %w", err)
	}
	if len(hosts) == 0 {
		return nil, nil, fmt.Errorf("%w: empty list of hosts returned from VC", ErrNoCandidateDatastores)
	}

	sharedDatastores := make([]*DatastoreInfo, 0)
	vsanDirectDatastores := make([]*DatastoreInfo, 0)
	for index, host := range hosts {
		accessibleDatastores, err := host.GetAllAccessibleDatastores(ctx)
		if err != nil {
			return nil, nil, err
		}
		if index == 0 {
			for _, accessibleDs := range accessibleDatastores {
				var dsType string
				if includevSANDirectDatastores {
					_, dsType, err = accessibleDs.GetDatastoreURLAndType(ctx)
					if err != nil {
						return nil, nil, logger.LogNewErrorf(log,
							"Unable to find datastore type and URL for %q. Error: %+v",
							accessibleDs.Reference().Value, err)
					}
				}
				if dsType == vsanDType {
					vsanDirectDatastores = append(vsanDirectDatastores, accessibleDs)
				} else {
					sharedDatastores = append(sharedDatastores, accessibleDs)
				}
			}
		} else {
			var sharedAccessibleDatastores []*DatastoreInfo
			for _, accessibleDs := range accessibleDatastores {
				var dsType string
				if includevSANDirectDatastores {
					_, dsType, err = accessibleDs.GetDatastoreURLAndType(ctx)
					if err != nil {
						return nil, nil, logger.LogNewErrorf(log,
							"Unable to find datastore type and URL for %q. Error: %+v",
							accessibleDs.Reference().Value, err)
					}
				}
				if dsType == vsanDType {
					vsanDirectDatastores = append(vsanDirectDatastores, accessibleDs)
					continue
				}
				// Intersect sharedDatastores with accessibleDatastores.
				for _, sharedDs := range sharedDatastores {
					// Intersection is performed based on the datastoreUrl as this
					// uniquely identifies the datastore.
					if sharedDs.Info.Url == accessibleDs.Info.Url {
						sharedAccessibleDatastores = append(sharedAccessibleDatastores, sharedDs)
						break
					}
				}
			}
			sharedDatastores = sharedAccessibleDatastores
		}
	}
	if len(sharedDatastores) == 0 && len(vsanDirectDatastores) == 0 {
		dsKind := "shared datastore"
		if includevSANDirectDatastores {
			dsKind = "shared or vSAN Direct datastore"
		}
		return nil, nil, fmt.Errorf("%w: no %s is accessible from the hosts of vCenter cluster %q",
			ErrNoCandidateDatastores, dsKind, clusterID)
	}
	log.Debugf("Found shared datastores: %+v and vSAN Direct datastores: %+v", sharedDatastores,
		vsanDirectDatastores)
	return sharedDatastores, vsanDirectDatastores, nil
}

// GetDatastoreInfoByURL returns info of a datastore found in given cluster
// whose URL matches the specified datastore URL.
// TODO: optimise this by caching the datastore URL to clusterID mapping or
// adding the clusterID as part of the CRD.
func GetDatastoreInfoByURL(ctx context.Context, vc *VirtualCenter,
	clusterIDs []string, dsURL string) (*DatastoreInfo, error) {
	log := logger.GetLogger(ctx)
	for _, clusterID := range clusterIDs {
		// Get all datastores in this cluster.
		datastoreInfos, err := vc.GetDatastoresByCluster(ctx, clusterID)
		if err != nil {
			log.Warnf("Not able to fetch datastores in cluster %q. Err: %v", clusterID, err)
			continue
		}

		for _, dsInfo := range datastoreInfos {
			if dsInfo.Info.Url == dsURL {
				return dsInfo, nil
			}
		}

		log.Debugf("datastore corresponding to URL %s not found in cluster %s", dsURL, clusterID)
	}

	return nil, fmt.Errorf("datastore with URL %q was not found in any of the vCenter clusters %v",
		dsURL, clusterIDs)
}

// isVsan67u3Release returns true if it is vSAN 67u3 Release of vCenter.
func isVsan67u3Release(ctx context.Context, m *defaultVirtualCenterManager, host commontypes.FQDN) (bool, error) {
	log := logger.GetLogger(ctx)
	log.Debug("Checking if vCenter version is of vsan 67u3 release")
	vc, err := m.GetVirtualCenter(ctx, host)
	if err != nil || vc == nil {
		log.Errorf("failed to get vcenter version. Err: %v", err)
		return false, err
	}
	version, ok := vc.ClientVersion()
	if !ok {
		return false, fmt.Errorf("vCenter %q has no active client, cannot determine its version", host)
	}
	log.Debugf("vCenter version is :%q", version)
	return version == cns.ReleaseVSAN67u3, nil
}

// IsvSphereVersion70U3orAbove checks if specified version is 7.0 Update 3 or
// higher. The method takes aboutInfo as input which contains details about
// VC version, build number and so on. If the version is 7.0 Update 3 or higher,
// returns true, else returns false along with appropriate errors for the failure.
func IsvSphereVersion70U3orAbove(ctx context.Context, aboutInfo types.AboutInfo) (bool, error) {
	log := logger.GetLogger(ctx)
	items := strings.Split(aboutInfo.Version, ".")
	version := strings.Join(items[:], "")
	// Convert version string to int: e.g. "7.0.3" to 703, "7.0.3.1" to 703.
	if len(version) >= 3 {
		vSphereVersionInt, err := strconv.Atoi(version[0:3])
		if err != nil {
			return false, logger.LogNewErrorf(log, "error while converting version %q to integer, err %+v", version, err)
		}
		// Check if the current vSphere version is 7.0.3 or higher.
		if vSphereVersionInt >= VSphere70u3Version {
			return true, nil
		}
	}
	// For all other versions.
	return false, nil
}

// IsvSphereVersion80U3orAbove checks if specified version is 8.0 Update 3 or
// higher. The method takes aboutInfo as input which contains details about
// VC version, build number and so on. If the version is 8.0 Update 3 or higher,
// returns true, else returns false along with appropriate errors for the failure.
func IsvSphereVersion80U3orAbove(ctx context.Context, aboutInfo types.AboutInfo) (bool, error) {
	log := logger.GetLogger(ctx)
	items := strings.Split(aboutInfo.Version, ".")
	version := strings.Join(items[:], "")
	// Convert version string to int: e.g. "8.0.3" to 803, "8.0.3.1" to 803.
	if len(version) >= 3 {
		vSphereVersionInt, err := strconv.Atoi(version[0:3])
		if err != nil {
			return false, logger.LogNewErrorf(log, "error while converting version %q to integer, err %+v", version, err)
		}
		// Check if the current vSphere version is 8.0.3 or higher.
		if vSphereVersionInt >= VSphere80u3Version {
			return true, nil
		}
	}
	// For all other versions.
	return false, nil
}

// IsvSphereVersion90orAbove checks if specified version is 9.0 or higher.
// The method takes aboutInfo{} as input which contains details about
// VC version, build number and so on.
// If the version is 9.0 or higher, the method returns true, else returns false
// along with appropriate errors during failure cases
func IsvSphereVersion90orAbove(ctx context.Context, aboutInfo types.AboutInfo) (bool, error) {
	log := logger.GetLogger(ctx)
	items := strings.Split(aboutInfo.Version, ".")
	if len(items) < 2 {
		return false, logger.LogNewErrorf(log, "unexpected vCenter version format %q", aboutInfo.Version)
	}
	// Compare major and minor separately, so that e.g. "10.0.0" is not read as 100.
	major, err := strconv.Atoi(items[0])
	if err != nil {
		return false, logger.LogNewErrorf(log, "error while converting version %q to integer, err %+v",
			aboutInfo.Version, err)
	}
	minor, err := strconv.Atoi(items[1])
	if err != nil {
		return false, logger.LogNewErrorf(log, "error while converting version %q to integer, err %+v",
			aboutInfo.Version, err)
	}
	return major*100+minor >= VSphere90VersionInt, nil
}

// IsvSphereVersion91orAbove checks if specified version is 9.1 or higher
// The method takes aboutInfo{} as input which contains details about
// VC version, build number and so on.
// If the version is 9.1 higher, the method returns true, else returns false
// along with appropriate errors during failure cases
func IsvSphereVersion91orAbove(ctx context.Context, aboutInfo types.AboutInfo) (bool, error) {
	log := logger.GetLogger(ctx)
	items := strings.Split(aboutInfo.Version, ".")
	version := strings.Join(items[:], "")
	if len(version) >= 3 {
		vSphereVersionInt, err := strconv.Atoi(version[0:3])
		if err != nil {
			return false, logger.LogNewErrorf(log, "error while converting version %q to integer, err %+v", version, err)
		}
		// Check if the current vSphere version is 9.1.0 or higher
		if vSphereVersionInt >= VSphere91VersionInt {
			return true, nil
		}
	}
	// For all other versions
	return false, nil
}

// IsVolumeCreationSuspended checks whether a given Datastore has cns.vmware.com/datastoreSuspended customValue
func IsVolumeCreationSuspended(ctx context.Context, datastoreInfo *DatastoreInfo) bool {
	log := logger.GetLogger(ctx)
	for _, customValField := range datastoreInfo.CustomValues {
		customVal := customValField.(*types.CustomFieldStringValue)
		if customVal.Value == cnsMgrDatastoreSuspended {
			log.Infof("Ignoring datastore %v as it is suspended. Datastore moref: %v", datastoreInfo.Info.Name,
				datastoreInfo.Datastore.Reference())
			return true
		}
	}
	return false
}

// FilterSuspendedDatastores filters out datastores which cns.vmware.com/datastoreSuspended customValue
func FilterSuspendedDatastores(ctx context.Context, datastoreInfoList []*DatastoreInfo) ([]*DatastoreInfo, error) {
	log := logger.GetLogger(ctx)
	var filteredList []*DatastoreInfo
	for _, ds := range datastoreInfoList {
		if !IsVolumeCreationSuspended(ctx, ds) {
			filteredList = append(filteredList, ds)
		}
	}
	if len(filteredList) == 0 {
		if len(datastoreInfoList) == 0 {
			return filteredList, logger.LogNewErrorf(log,
				"no datastores are available for volume creation: no candidate datastores were found")
		}
		return filteredList, logger.LogNewErrorf(log,
			"no datastores are available for volume creation: all %d candidate datastore(s) have the custom "+
				"value cns.vmware.com/datastoreSuspended set", len(datastoreInfoList))
	}
	log.Infof("Filtered list of datastores after removing suspended ones are: %+v", filteredList)
	return filteredList, nil
}

// IsInvalidLoginError checks if the error is due to invalid credentials (*types.InvalidLogin).
//
// The govmomi client returns a soap.soapFaultError containing *types.InvalidLogin as the
// underlying VimFault. We also check the error message as a fallback.
func IsInvalidLoginError(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}

	// Check if it's a soap.soapFaultError containing InvalidLogin
	// This is the primary check that catches the actual error from vCenter
	if soap.IsSoapFault(err) {
		soapFault := soap.ToSoapFault(err)
		if soapFault != nil && soapFault.VimFault() != nil {
			// Both shapes are checked on purpose. A fault decoded off the wire
			// comes back as a value, while one constructed in-process (govmomi
			// helpers, vcsim) is a pointer, and matching only the pointer left
			// the real-vCenter case to the message fallback below.
			switch soapFault.VimFault().(type) {
			case *types.InvalidLogin, types.InvalidLogin:
				return true
			}
		}
	}

	// Fallback: check if the error message contains the InvalidLogin text
	// This handles edge cases where type checking doesn't work
	if strings.Contains(err.Error(), "Cannot complete login due to an incorrect user name or password") {
		return true
	}

	return false
}
