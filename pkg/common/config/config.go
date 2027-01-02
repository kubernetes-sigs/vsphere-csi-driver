/*
Copyright 2019 The Kubernetes Authors.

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

package config

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"

	cnstypes "github.com/vmware/govmomi/cns/types"
	vsanfstypes "github.com/vmware/govmomi/vsan/vsanfs/types"
	"gopkg.in/gcfg.v1"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

const (
	// DefaultVCenterPort is the default port used to access vCenter.
	DefaultVCenterPort string = "443"
	// DefaultGCPort is the default port used to access Supervisor Cluster.
	DefaultGCPort string = "6443"
	// DefaultCloudConfigPath is the default path of csi config file.
	DefaultCloudConfigPath = "/etc/cloud/csi-vsphere.conf"
	// DefaultGCConfigPath is the default path of GC config file.
	DefaultGCConfigPath = "/etc/cloud/pvcsi-config/cns-csi.conf"
	// SupervisorCAFilePath is the file path of certificate in Supervisor
	// Clusters. This is needed to establish VC connection.
	SupervisorCAFilePath = "/etc/vmware/wcp/tls/vmca.pem"
	// EnvVSphereCSIConfig contains the path to the CSI vSphere Config.
	EnvVSphereCSIConfig = "VSPHERE_CSI_CONFIG"
	// EnvGCConfig contains the path to the CSI GC Config.
	EnvGCConfig = "GC_CONFIG"
	// DefaultpvCSIProviderPath is the default path of pvCSI provider config.
	DefaultpvCSIProviderPath = "/etc/cloud/pvcsi-provider"
	// DefaultSupervisorFSSConfigMapName is the default name of Feature states
	// config map in Supervisor cluster. This configmap is also replicated by
	// the supervisor unto any TKGS deployed on it.
	DefaultSupervisorFSSConfigMapName = "csi-feature-states"
	// DefaultInternalFSSConfigMapName is the default name of feature states
	// config map used in pvCSI and Vanilla drivers.
	DefaultInternalFSSConfigMapName = "internal-feature-states.csi.vsphere.vmware.com"
	// DefaultCSINamespace is the default namespace for CNS-CSI and pvCSI drivers.
	DefaultCSINamespace = "vmware-system-csi"
	// EnvCSINamespace specifies the namespace in which CSI driver is installed.
	EnvCSINamespace = "CSI_NAMESPACE"
	// DefaultCnsRegisterVolumesCleanupIntervalInMin is the default time
	// interval after which successful CnsRegisterVolumes will be cleaned up.
	// Current default value is set to 12 hours
	DefaultCnsRegisterVolumesCleanupIntervalInMin = 720
	// DefaultCnsPVCProtectionCleanupIntervalInMin is the default time interval after which
	// orphaned PVCs will be cleaned up.
	// Current default value is set to 10 minutes
	DefaultCnsPVCProtectionCleanupIntervalInMin = 10
	// DefaultVolumeMigrationCRCleanupIntervalInMin is the default time interval
	// after which stale CnsVSphereVolumeMigration CRs will be cleaned up.
	// Current default value is set to 2 hours.
	DefaultVolumeMigrationCRCleanupIntervalInMin = 120
	// DefaultCSIAuthCheckIntervalInMin is the default time interval to refresh
	// DatastoreMap.
	DefaultCSIAuthCheckIntervalInMin = 5
	// DefaultCSIFetchPreferredDatastoresIntervalInMin is the default time interval
	// after which the preferred datastores list is refreshed in the driver.
	DefaultCSIFetchPreferredDatastoresIntervalInMin = 5
	// DefaultCnsVolumeOperationRequestCleanupIntervalInMin is the default time
	// interval after which stale CnsVSphereVolumeMigration CRs will be cleaned up.
	// Current default value is set to 15 minutes.
	DefaultCnsVolumeOperationRequestCleanupIntervalInMin = 15
	// DefaultGlobalMaxSnapshotsPerBlockVolume is the default maximum number of block volume snapshots per volume.
	DefaultGlobalMaxSnapshotsPerBlockVolume = 3
	// MaxNumberOfTopologyCategories is the max number of topology domains/categories allowed.
	MaxNumberOfTopologyCategories = 5
	// TopologyLabelsDomain is the domain name used to identify user-defined
	// topology labels applied on the node by vSphere CSI driver.
	TopologyLabelsDomain = "topology.csi.vmware.com"
	// DefaultQueryLimit is the default number of volumes to be fetched from CNS QueryAll API
	// Current default value is set to 10000
	DefaultQueryLimit = 10000
	// DefaultListVolumeThreshold specifies the default maximum number of differences in volumes between CNS
	// and kubernetes
	DefaultListVolumeThreshold = 50
	// supervisorIDPrefix is added before the SupervisorID
	// Using this CNS UI can form an appropriate URL to navigate from CNS UI to WCP UI
	supervisorIDPrefix = "vSphereSupervisorID-"
	// TKCKind refers to the kind of TKC cluster being used.
	TKCKind = "TanzuKubernetesCluster"
	// TKCAPIVersion refers to the version of TanzuKubernetesCluster object currently being used.
	TKCAPIVersion = "run.tanzu.vmware.com/v1alpha1"
	// ClusterIDConfigMapName refers to the name of the immutable ConfigMap used to store cluster ID
	ClusterIDConfigMapName = "vsphere-csi-cluster-id"
)

// Errors
var (
	// ErrUsernameMissing is returned when the provided username is empty and
	// vc-session-manager-url is not configured as an alternative.
	ErrUsernameMissing = errors.New("username or vc-session-manager-url is missing for a vCenter; " +
		"the affected vCenter is named in the driver log")

	// ErrInvalidUsername is returned when vCenter username provided in vSphere config
	// secret is invalid. e.g. If username is not a fully qualified domain name, then
	// it will be considered as invalid username.
	ErrInvalidUsername = errors.New("username is invalid, make sure it is a fully qualified domain username")

	// ErrPasswordMissing is returned when the provided password is empty and
	// vc-session-manager-url is not configured as an alternative.
	ErrPasswordMissing = errors.New("password or vc-session-manager-url is missing for a vCenter; " +
		"the affected vCenter is named in the driver log")

	// ErrSDDCNameMissing is returned when vsphere-service-account is set and a
	// VirtualCenter section has no sddc-name.
	ErrSDDCNameMissing = errors.New("sddc-name is missing while vsphere-service-account is set")

	// ErrCredentialsWithServiceAccount is returned when vsphere-service-account is
	// set together with a literal user or password.
	ErrCredentialsWithServiceAccount = errors.New(
		"user and password must not be set while vsphere-service-account is set")

	// ErrInvalidVCenterIP is returned when the provided vCenter IP address is
	// missing from the provided configuration.
	ErrInvalidVCenterIP = errors.New("vsphere.conf does not have the VirtualCenter IP address specified")

	// ErrMissingVCenter is returned when the provided configuration does not
	// define any vCenters.
	ErrMissingVCenter = errors.New("no vCenter is defined in the vSphere config")

	// ErrClusterIDCharLimit is returned when the provided cluster id is more
	// than 64 characters.
	ErrClusterIDCharLimit = errors.New("cluster id must not exceed 64 characters")

	// ErrSupervisorIDCharLimit is returned when the provided supervisor id is more
	// than 64 characters.
	ErrSupervisorIDCharLimit = errors.New("supervisor id must not exceed 64 characters")

	// ErrMissingEndpoint is returned when the provided configuration does not
	// define any endpoints.
	ErrMissingEndpoint = errors.New("no Supervisor Cluster endpoint defined in Guest Cluster config")

	// ErrMissingTanzuKubernetesClusterUID is returned when the provided
	// configuration does not define any TanzuKubernetesClusterUID.
	ErrMissingTanzuKubernetesClusterUID = errors.New("no Tanzu Kubernetes Cluster UID defined in Guest Cluster config")

	// ErrInvalidNetPermission is returned when the value of Permission in
	// NetPermissions is not among the ones listed.
	ErrInvalidNetPermission = errors.New("invalid value for Permissions under NetPermission Config: " +
		"allowed values are READ_WRITE, READ_ONLY and NO_ACCESS; the offending entry is named in the driver log")

	// ErrMissingTopologyCategoriesForMultiVCenterSetup is returned when the TopologyCategories are not specified for
	// Multi vCenter deployment
	ErrMissingTopologyCategoriesForMultiVCenterSetup = errors.New("vsphere CSI config requires " +
		"topology-categories to be specified for multi vCenter deployment")

	// ErrMaxVCenterSupportedForMultiVCenterSetup is returned when vSphere config secret has more than 5 vCenter
	// servers
	ErrMaxVCenterSupportedForMultiVCenterSetup = errors.New("max 5 vCenters are supported for multi " +
		"vCenter deployment")
)

// GeneratedVanillaClusterID is used to save unique cluster ID generated
// internally when clusterID is not provided by user in vSphere
// config secret for vanilla k8s deployments.
// Scope of this variable is limited to csi-controller container,
// we are using wrapper function in syncer container to get the
// internally generated cluster ID.
var GeneratedVanillaClusterID string

func getEnvKeyValue(match string, partial bool) (string, string, error) {
	for _, e := range os.Environ() {
		pair := strings.Split(e, "=")
		if len(pair) != 2 {
			continue
		}

		key := pair[0]
		value := pair[1]

		if partial && strings.Contains(key, match) {
			return key, value, nil
		}

		if strings.Compare(key, match) == 0 {
			return key, value, nil
		}
	}

	matchType := "match"
	if partial {
		matchType = "partial match"
	}

	return "", "", fmt.Errorf("failed to find %s with %s", matchType, match)
}

// FromEnv initializes the provided configuration object with values
// obtained from environment variables. If an environment variable is set
// for a property that's already initialized, the environment variable's value
// takes precedence.
func FromEnv(ctx context.Context, cfg *Config) error {
	if cfg == nil {
		return fmt.Errorf("config object cannot be nil")
	}
	log := logger.GetLogger(ctx)
	// Init.
	if cfg.VirtualCenter == nil {
		cfg.VirtualCenter = make(map[types.FQDN]*VirtualCenterConfig)
	}

	// Globals.
	if v := os.Getenv("VSPHERE_VCENTER"); v != "" {
		cfg.Global.VCenterIP = types.NewFQDN(v)
	}
	if v := os.Getenv("VSPHERE_PORT"); v != "" {
		cfg.Global.VCenterPort = v
	}
	if v := os.Getenv("VSPHERE_USER"); v != "" {
		cfg.Global.User = v
	}
	if v := os.Getenv("VSPHERE_PASSWORD"); v != "" {
		cfg.Global.Password = v
	}
	if v := os.Getenv("VSPHERE_DATACENTER"); v != "" {
		cfg.Global.Datacenters = v
	}
	if v := os.Getenv("VSPHERE_INSECURE"); v != "" {
		InsecureFlag, err := strconv.ParseBool(v)
		if err != nil {
			log.Errorf("failed to parse VSPHERE_INSECURE: %s", err)
		} else {
			cfg.Global.InsecureFlag = InsecureFlag
		}
	}
	if v := os.Getenv("VSPHERE_LABEL_REGION"); v != "" {
		cfg.Labels.Region = v
	}
	if v := os.Getenv("VSPHERE_LABEL_ZONE"); v != "" {
		cfg.Labels.Zone = v
	}
	if v := os.Getenv("GLOBAL_MAX_SNAPSHOTS_PER_BLOCK_VOLUME"); v != "" {
		maxSnaps, err := strconv.Atoi(v)
		if err != nil {
			log.Errorf("failed to parse GLOBAL_MAX_SNAPSHOTS_PER_BLOCK_VOLUME: %s", err)
		} else {
			cfg.Snapshot.GlobalMaxSnapshotsPerBlockVolume = maxSnaps
		}
	}
	if v := os.Getenv("GRANULAR_MAX_SNAPSHOTS_PER_BLOCK_VOLUME_VSAN"); v != "" {
		maxSnaps, err := strconv.Atoi(v)
		if err != nil {
			log.Errorf("failed to parse GRANULAR_MAX_SNAPSHOTS_PER_BLOCK_VOLUME_VSAN: %s", err)
		} else {
			cfg.Snapshot.GranularMaxSnapshotsPerBlockVolumeInVSAN = maxSnaps
		}
	}
	if v := os.Getenv("GRANULAR_MAX_SNAPSHOTS_PER_BLOCK_VOLUME_VVOL"); v != "" {
		maxSnaps, err := strconv.Atoi(v)
		if err != nil {
			log.Errorf("failed to parse GRANULAR_MAX_SNAPSHOTS_PER_BLOCK_VOLUME_VVOL: %s", err)
		} else {
			cfg.Snapshot.GranularMaxSnapshotsPerBlockVolumeInVVOL = maxSnaps
		}
	}
	// Build VirtualCenter from ENVs.
	for _, e := range os.Environ() {
		pair := strings.Split(e, "=")

		if len(pair) != 2 {
			continue
		}

		key := pair[0]
		value := pair[1]

		if strings.HasPrefix(key, "VSPHERE_VCENTER_") && len(value) > 0 {
			id := strings.TrimPrefix(key, "VSPHERE_VCENTER_")
			vcenter := value

			_, username, errUsername := getEnvKeyValue("VCENTER_"+id+"_USERNAME", false)
			if errUsername != nil {
				username = cfg.Global.User
			}
			_, password, errPassword := getEnvKeyValue("VCENTER_"+id+"_PASSWORD", false)
			if errPassword != nil {
				password = cfg.Global.Password
			}
			_, port, errPort := getEnvKeyValue("VCENTER_"+id+"_PORT", false)
			if errPort != nil {
				port = cfg.Global.VCenterPort
			}
			insecureFlag := false
			_, insecureTmp, errInsecure := getEnvKeyValue("VCENTER_"+id+"_INSECURE", false)
			if errInsecure != nil {
				insecureFlagTmp, errTmp := strconv.ParseBool(insecureTmp)
				if errTmp == nil {
					insecureFlag = insecureFlagTmp
				}
			}
			_, datacenters, errDatacenters := getEnvKeyValue("VCENTER_"+id+"_DATACENTERS", false)
			if errDatacenters != nil {
				datacenters = cfg.Global.Datacenters
			}
			cfg.VirtualCenter[types.NewFQDN(vcenter)] = &VirtualCenterConfig{
				User:         username,
				Password:     password,
				VCenterPort:  port,
				InsecureFlag: insecureFlag,
				Datacenters:  datacenters,
			}
		}
	}
	if _, exists := cfg.VirtualCenter[cfg.Global.VCenterIP]; !cfg.Global.VCenterIP.IsEmpty() && !exists {
		cfg.VirtualCenter[cfg.Global.VCenterIP] = &VirtualCenterConfig{
			User:         cfg.Global.User,
			Password:     cfg.Global.Password,
			VCenterPort:  cfg.Global.VCenterPort,
			InsecureFlag: cfg.Global.InsecureFlag,
			Datacenters:  cfg.Global.Datacenters,
		}
	}
	err := validateConfig(ctx, cfg)
	if err != nil {
		return err
	}

	return nil
}

// Check if username is valid or not. If username is not a fully qualified domain name, then
// we consider it as an invalid username.
func isValidvCenterUsernameWithDomain(username string) bool {
	// Regular expression to validate vCenter server username.
	// Allowed username is in the format "userName@domainName" or "domainName\\userName".
	// If domain name is not provided in username, then functions like HasUserPrivilegeOnEntities
	// doesn't return any entity for given user and eventually volume creation fails.
	regex := `^(?:[a-zA-Z0-9.-]+\\[a-zA-Z0-9._-]+|[a-zA-Z0-9._@-]+@[a-zA-Z0-9.-]+)$`
	match, _ := regexp.MatchString(regex, username)
	return match
}

// IsValidvCenterUsernameWithDomain reports whether username is fully qualified, that is
// userName@domainName or domainName\userName.
func IsValidvCenterUsernameWithDomain(username string) bool {
	return isValidvCenterUsernameWithDomain(username)
}

func validateConfig(ctx context.Context, cfg *Config) error {
	log := logger.GetLogger(ctx)
	// Fix default global values.
	if cfg.Global.VCenterPort == "" {
		cfg.Global.VCenterPort = DefaultVCenterPort
	}
	// Must have at least one vCenter defined.
	if len(cfg.VirtualCenter) == 0 {
		log.Error(ErrMissingVCenter)
		return ErrMissingVCenter
	}
	if len(cfg.VirtualCenter) > 5 {
		log.Error(ErrMaxVCenterSupportedForMultiVCenterSetup)
		return ErrMaxVCenterSupportedForMultiVCenterSetup
	}
	// Cluster ID should not exceed 64 characters.
	if len(cfg.Global.ClusterID) > 64 {
		log.Error(ErrClusterIDCharLimit)
		return ErrClusterIDCharLimit
	}
	// SupervisorID should not exceed 64 characters.
	if len(cfg.Global.SupervisorID) > 64 {
		log.Error(ErrSupervisorIDCharLimit)
		return ErrSupervisorIDCharLimit
	}
	if len(cfg.VirtualCenter) > 1 && strings.TrimSpace(cfg.Labels.TopologyCategories) == "" {
		log.Error(ErrMissingTopologyCategoriesForMultiVCenterSetup)
		return ErrMissingTopologyCategoriesForMultiVCenterSetup
	}
	var setCfgGlobalvCenter bool
	if len(cfg.VirtualCenter) == 1 {
		setCfgGlobalvCenter = true
	}
	for vcServer, vcConfig := range cfg.VirtualCenter {
		log.Debugf("Initializing vc server %s", vcServer)
		if vcServer.IsEmpty() {
			log.Error(ErrInvalidVCenterIP)
			return ErrInvalidVCenterIP
		}

		if cfg.Global.VSphereServiceAccount != "" {
			// The credentials are filled in after validation, from the service account's Secret,
			// so they are neither required nor allowed here.
			if vcConfig.SDDCName == "" {
				log.Errorf("sddc-name should be configured for vc %s when vsphere-service-account is set", vcServer)
				return ErrSDDCNameMissing
			}
			if vcConfig.User != "" || vcConfig.Password != "" || cfg.Global.User != "" || cfg.Global.Password != "" {
				log.Errorf("user and password are configured for vc %s while vsphere-service-account is set", vcServer)
				return ErrCredentialsWithServiceAccount
			}
		} else {
			if vcConfig.User == "" {
				vcConfig.User = cfg.Global.User
				if vcConfig.User == "" && vcConfig.VCSessionManagerURL == "" {
					log.Errorf("vcConfig.User or vcConfig.VCSessionManagerURL should be configured for vc %s!", vcServer)
					return ErrUsernameMissing
				}
			}

			// vCenter server username provided in vSphere config secret should contain domain name,
			// CSI driver will crash if username doesn't contain domain name.
			if !isValidvCenterUsernameWithDomain(vcConfig.User) && vcConfig.VCSessionManagerURL == "" {
				log.Errorf("username specified in vSphere config secret for vc %s is invalid, "+
					"make sure that username is a fully qualified domain name.", vcServer)
				return ErrInvalidUsername
			}

			if vcConfig.Password == "" {
				vcConfig.Password = cfg.Global.Password
				if vcConfig.Password == "" && vcConfig.VCSessionManagerURL == "" {
					log.Errorf("vcConfig.Password or vcConfig.VCSessionManagerURL should be configured for vc %s!", vcServer)
					return ErrPasswordMissing
				}
			}
		}
		if vcConfig.VCenterPort == "" {
			vcConfig.VCenterPort = cfg.Global.VCenterPort
		}
		if vcConfig.Datacenters == "" {
			if cfg.Global.Datacenters != "" {
				vcConfig.Datacenters = cfg.Global.Datacenters
			}
		}
		insecure := vcConfig.InsecureFlag
		if !insecure {
			vcConfig.InsecureFlag = cfg.Global.InsecureFlag
		}
		if setCfgGlobalvCenter && cfg.Global.VCenterIP.IsEmpty() {
			cfg.Global.VCenterIP = vcServer
		}
		// Print out the config.
		log.Debugf("vc server %s config: %s", vcServer, vcConfig)
	}

	clusterFlavor, err := GetClusterFlavor(ctx)
	if err != nil {
		return err
	}
	if cfg.NetPermissions == nil {
		// If no net permissions are given, assume default.
		log.Debug("No Net Permissions given in Config. Using default permissions.")
		if clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
			cfg.NetPermissions = map[string]*NetPermissionConfig{"#": GetDefaultNetPermission()}
		}
	} else {
		for key, netPerm := range cfg.NetPermissions {
			if netPerm.Permissions == "" {
				netPerm.Permissions = vsanfstypes.VsanFileShareAccessTypeREAD_WRITE
			} else if netPerm.Permissions != vsanfstypes.VsanFileShareAccessTypeNO_ACCESS &&
				netPerm.Permissions != vsanfstypes.VsanFileShareAccessTypeREAD_ONLY &&
				netPerm.Permissions != vsanfstypes.VsanFileShareAccessTypeREAD_WRITE {
				log.Errorf("Invalid value %s for Permissions under NetPermission Config %s", netPerm.Permissions, key)
				return ErrInvalidNetPermission
			}
			if netPerm.Ips == "" {
				netPerm.Ips = "*"
			}
		}
	}

	if cfg.Global.CnsRegisterVolumesCleanupIntervalInMin == 0 {
		cfg.Global.CnsRegisterVolumesCleanupIntervalInMin = DefaultCnsRegisterVolumesCleanupIntervalInMin
	}
	if cfg.Global.CnsPVCProtectionCleanupIntervalInMin == 0 {
		cfg.Global.CnsPVCProtectionCleanupIntervalInMin = DefaultCnsPVCProtectionCleanupIntervalInMin
	}
	if cfg.Global.VolumeMigrationCRCleanupIntervalInMin == 0 {
		cfg.Global.VolumeMigrationCRCleanupIntervalInMin = DefaultVolumeMigrationCRCleanupIntervalInMin
	}
	if cfg.Global.CSIAuthCheckIntervalInMin == 0 {
		cfg.Global.CSIAuthCheckIntervalInMin = DefaultCSIAuthCheckIntervalInMin
	}
	if cfg.Global.CSIFetchPreferredDatastoresIntervalInMin == 0 {
		cfg.Global.CSIFetchPreferredDatastoresIntervalInMin = DefaultCSIFetchPreferredDatastoresIntervalInMin
	}
	if cfg.Global.CnsVolumeOperationRequestCleanupIntervalInMin == 0 {
		cfg.Global.CnsVolumeOperationRequestCleanupIntervalInMin =
			DefaultCnsVolumeOperationRequestCleanupIntervalInMin
	}
	if cfg.Snapshot.GlobalMaxSnapshotsPerBlockVolume == 0 {
		cfg.Snapshot.GlobalMaxSnapshotsPerBlockVolume = DefaultGlobalMaxSnapshotsPerBlockVolume
	}

	// Labels section validation - the customer can either provide topology
	// domain info using zone,region parameters or by using the topologyCategories
	// parameter. Specifying all the 3 parameters is not allowed.
	if strings.TrimSpace(cfg.Labels.TopologyCategories) != "" &&
		(strings.TrimSpace(cfg.Labels.Zone) != "" || strings.TrimSpace(cfg.Labels.Region) != "") {
		return logger.LogNewErrorf(log,
			"zone and region parameters should be skipped when topologyCategories is specified.")
	}

	// Validate length of topologyCategories in Labels section
	if strings.TrimSpace(cfg.Labels.TopologyCategories) != "" {
		if len(strings.Split(cfg.Labels.TopologyCategories, ",")) > MaxNumberOfTopologyCategories {
			return logger.LogNewErrorf(log, "maximum limit of topology categories exceeded. Only %d allowed.",
				MaxNumberOfTopologyCategories)
		}
	}

	// Validate topology labels specified in TopologyCategory section.
	betaDomain := strings.Split(corev1.LabelFailureDomainBetaZone, "/")[0]
	gaDomain := strings.Split(corev1.LabelTopologyZone, "/")[0]
	for key, categoryInfo := range cfg.TopologyCategory {
		topoDomain := strings.Split(categoryInfo.Label, "/")[0]
		if topoDomain != betaDomain && topoDomain != gaDomain && topoDomain != TopologyLabelsDomain {
			return logger.LogNewErrorf(log, "unrecognised topology label %q used for topology category %q",
				categoryInfo.Label, key)
		}
	}

	if cfg.Global.QueryLimit == 0 {
		cfg.Global.QueryLimit = DefaultQueryLimit
		log.Debugf("Setting default queryLimit to %v", cfg.Global.QueryLimit)
	}

	if cfg.Global.ListVolumeThreshold == 0 {
		cfg.Global.ListVolumeThreshold = DefaultListVolumeThreshold
		log.Debugf("Setting default list volume threshold to %v", cfg.Global.ListVolumeThreshold)
	}
	return nil
}

// ReadConfig parses vSphere cloud config file and stores it into VSphereConfig.
// Environment variables are also checked.
func ReadConfig(ctx context.Context, config io.Reader) (*Config, error) {
	log := logger.GetLogger(ctx)
	if config == nil {
		return nil, fmt.Errorf("vSphere CSI config could not be read: no config file was provided to the driver")
	}
	cfg := &Config{}
	if err := gcfg.FatalOnly(gcfg.ReadInto(cfg, config)); err != nil {
		err = redactConfigParseError(err)
		log.Errorf("error while reading config file: %+v", err)
		return nil, fmt.Errorf("failed to parse the vSphere config: %w", err)
	}
	if err := buildVirtualCenterMap(ctx, cfg); err != nil {
		return nil, err
	}
	// Env Vars should override config file entries if present.
	if err := FromEnv(ctx, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// buildVirtualCenterMap builds the FQDN-keyed cfg.VirtualCenter from the raw,
// gcfg-populated cfg.VirtualCenterRaw, which is section-name-keyed and may
// carry any casing the operator used in the config file.
func buildVirtualCenterMap(ctx context.Context, cfg *Config) error {
	log := logger.GetLogger(ctx)
	cfg.VirtualCenter = make(map[types.FQDN]*VirtualCenterConfig, len(cfg.VirtualCenterRaw))
	for host, vcConfig := range cfg.VirtualCenterRaw {
		fqdn := types.NewFQDN(host)
		if _, exists := cfg.VirtualCenter[fqdn]; exists {
			return logger.LogNewErrorf(log,
				"duplicate vCenter entry %q in config after normalizing case", host)
		}
		cfg.VirtualCenter[fqdn] = vcConfig
	}
	return nil
}

// GetCnsconfig returns Config from specified config file path.
func GetCnsconfig(ctx context.Context, cfgPath string) (*Config, error) {
	log := logger.GetLogger(ctx)
	log.Debugf("GetCnsconfig called with cfgPath: %s", cfgPath)
	var cfg *Config
	// Read in the vsphere.conf if it exists.
	if _, err := os.Stat(cfgPath); os.IsNotExist(err) {
		log.Infof("Could not stat %s (file not found), reading config params from env", cfgPath)
		// Config from Env var only.
		cfg = &Config{}
		if fromEnvErr := FromEnv(ctx, cfg); fromEnvErr != nil {
			log.Errorf("Failed to get config params from env. Err: %v", fromEnvErr)
			return cfg, err
		}
	} else {
		config, err := os.Open(cfgPath)
		if err != nil {
			log.Errorf("failed to open %s. Err: %v", cfgPath, err)
			return cfg, err
		}
		cfg, err = ReadConfig(ctx, config)
		if err != nil {
			log.Errorf("failed to parse config. Err: %v", err)
			return cfg, err
		}
		if cfg.Global.SupervisorID != "" {
			cfg.Global.SupervisorID = supervisorIDPrefix + cfg.Global.SupervisorID
		}

		if GeneratedVanillaClusterID != "" {
			cfg.Global.ClusterID = GeneratedVanillaClusterID
		}
	}
	return cfg, nil
}

// GetDefaultNetPermission returns the default file share net permission.
func GetDefaultNetPermission() *NetPermissionConfig {
	return &NetPermissionConfig{
		RootSquash:  false,
		Permissions: vsanfstypes.VsanFileShareAccessTypeREAD_WRITE,
		Ips:         "*",
	}
}

// FromEnvToGC initializes the provided configuration object with values
// obtained from environment variables. If an environment variable is set
// for a property that's already initialized, the environment variable's value
// takes precedence.
func FromEnvToGC(ctx context.Context, cfg *Config) error {
	if cfg == nil {
		return fmt.Errorf("config object cannot be nil")
	}
	if v := os.Getenv("WCP_ENDPOINT"); v != "" {
		cfg.GC.Endpoint = v
	}
	if v := os.Getenv("WCP_PORT"); v != "" {
		cfg.GC.Port = v
	}
	if v := os.Getenv("WCP_TanzuKubernetesClusterUID"); v != "" {
		cfg.GC.TanzuKubernetesClusterUID = v
	}

	err := validateGCConfig(ctx, cfg)
	if err != nil {
		return err
	}
	return nil
}

// ReadGCConfig parses gc config file and stores it into GCConfig.
// Environment variables are also checked.
func ReadGCConfig(ctx context.Context, config io.Reader) (*Config, error) {
	if config == nil {
		return nil, fmt.Errorf("guest cluster config file was not provided")
	}
	cfg := &Config{}
	if err := gcfg.FatalOnly(gcfg.ReadInto(cfg, config)); err != nil {
		return nil, redactConfigParseError(err)
	}
	if err := buildVirtualCenterMap(ctx, cfg); err != nil {
		return nil, err
	}
	// Env Vars should override config file entries if present.
	if err := FromEnvToGC(ctx, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// GetGCconfig returns Config from specified config file path.
func GetGCconfig(ctx context.Context, cfgPath string) (*Config, error) {
	log := logger.GetLogger(ctx)
	log.Debugf("Get Guest Cluster config called with cfgPath: %s", cfgPath)
	var cfg *Config
	if _, err := os.Stat(cfgPath); os.IsNotExist(err) {
		// Config from Env var only.
		cfg = &Config{}
		if err := FromEnvToGC(ctx, cfg); err != nil {
			log.Errorf("Error reading guest cluster configuration file. Err: %v", err)
			return cfg, err
		}
	} else {
		config, err := os.Open(cfgPath)
		if err != nil {
			log.Errorf("failed to open %s. Err: %v", cfgPath, err)
			return cfg, err
		}
		cfg, err = ReadGCConfig(ctx, config)
		if err != nil {
			log.Errorf("failed to parse config. Err: %v", err)
			return cfg, err
		}
	}
	// Set default GCPort if Port is still empty.
	if cfg.GC.Port == "" {
		cfg.GC.Port = DefaultGCPort
	}
	return cfg, nil
}

// validateGCConfig validates that Guest Cluster config contains all the
// necessary fields.
func validateGCConfig(ctx context.Context, cfg *Config) error {
	log := logger.GetLogger(ctx)
	if cfg.GC.Endpoint == "" {
		log.Error(ErrMissingEndpoint)
		return ErrMissingEndpoint
	}
	if cfg.GC.TanzuKubernetesClusterUID == "" {
		log.Error(ErrMissingTanzuKubernetesClusterUID)
		return ErrMissingTanzuKubernetesClusterUID
	}
	// ClusterAPIVersion and ClusterKind parameters have been introduced for the uTKGS effort.
	// To maintain backward compatibility with GCs created with TKC objects,
	// we will default to the old configuration if these values are not present.
	if cfg.GC.ClusterAPIVersion == "" {
		cfg.GC.ClusterAPIVersion = TKCAPIVersion
	}
	if cfg.GC.ClusterKind == "" {
		cfg.GC.ClusterKind = TKCKind
	}
	return nil
}

// GetSupervisorNamespace returns the supervisor namespace in which this guest
// cluster is deployed.
func GetSupervisorNamespace(ctx context.Context) (string, error) {
	log := logger.GetLogger(ctx)
	const (
		namespaceFile = DefaultpvCSIProviderPath + "/namespace"
	)
	namespace, err := os.ReadFile(namespaceFile)
	if err != nil {
		log.Errorf("Expected to load namespace from %s, but got err: %v", namespaceFile, err)
		return "", err
	}
	return string(namespace), nil
}

// GetClusterFlavor returns the cluster flavor based on the env variable set in
// the driver deployment file.
func GetClusterFlavor(ctx context.Context) (cnstypes.CnsClusterFlavor, error) {
	log := logger.GetLogger(ctx)
	// CLUSTER_FLAVOR is defined only in Supervisor and Guest cluster deployments.
	// If it is empty, it is implied that cluster flavor is Vanilla K8S.
	clusterFlavor := cnstypes.CnsClusterFlavor(os.Getenv("CLUSTER_FLAVOR"))
	if strings.TrimSpace(string(clusterFlavor)) == "" {
		return cnstypes.CnsClusterFlavorVanilla, nil
	} else if clusterFlavor == cnstypes.CnsClusterFlavorGuest ||
		clusterFlavor == cnstypes.CnsClusterFlavorWorkload ||
		clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		return clusterFlavor, nil
	}
	errMsg := fmt.Sprintf("unrecognized value %q set for CLUSTER_FLAVOR: use GUEST_CLUSTER, WORKLOAD or VANILLA, "+
		"or leave it unset for vanilla Kubernetes", string(clusterFlavor))
	log.Error(errMsg)
	return "", fmt.Errorf("%s", errMsg)
}

// PostProcessor completes a Config after it has been read and validated, from sources that
// only exist at runtime (the vCenter credentials and vSAN file-share settings kept in the
// Supervisor's API server).
type PostProcessor func(ctx context.Context, cfg *Config) error

var (
	postProcessorMu sync.RWMutex
	postProcessor   PostProcessor
)

// SetPostProcessor registers the PostProcessor that GetConfig runs on Supervisor configs. The
// registration lives outside this package because it depends on the feature state switches and
// the Kubernetes client, which in turn depend on this package.
func SetPostProcessor(p PostProcessor) {
	postProcessorMu.Lock()
	defer postProcessorMu.Unlock()
	postProcessor = p
}

func runPostProcessor(ctx context.Context, cfg *Config) error {
	postProcessorMu.RLock()
	p := postProcessor
	postProcessorMu.RUnlock()
	if p == nil {
		if cfg.Global.VSphereServiceAccount != "" {
			return errors.New("vsphere-service-account is set but the driver has no source registered to load the " +
				"vCenter credentials")
		}
		return nil
	}
	return p(ctx, cfg)
}

// GetConfig loads configuration from secret and returns config object.
func GetConfig(ctx context.Context) (*Config, error) {
	var cfg *Config
	log := logger.GetLogger(ctx)
	var err error
	cfgPath := GetConfigPath(ctx)
	if cfgPath == DefaultGCConfigPath {
		cfg, err = GetGCconfig(ctx, cfgPath)
		if err != nil {
			log.Errorf("GetGCconfig failed with err: %v", err)
			return cfg, err
		}
	} else {
		cfg, err = GetCnsconfig(ctx, cfgPath)
		if err != nil {
			log.Errorf("GetCnsconfig failed with err: %v", err)
			return cfg, err
		}
		if err = runPostProcessor(ctx, cfg); err != nil {
			log.Errorf("failed to complete the config from its runtime sources: %v", err)
			return cfg, err
		}
	}
	return cfg, err
}

// InitConfigInfo initializes the ConfigurationInfo struct.
func InitConfigInfo(ctx context.Context) (*ConfigurationInfo, error) {
	log := logger.GetLogger(ctx)
	cfg, err := GetConfig(ctx)
	if err != nil {
		log.Errorf("failed to read config. Error: %+v", err)
		return nil, err
	}
	configInfo := NewConfigurationInfo(cfg)
	return configInfo, nil
}

// GetConfigPath returns ConfigPath depending on the environment variable
// specified and the cluster flavor set.
func GetConfigPath(ctx context.Context) string {
	var cfgPath string
	clusterFlavor := cnstypes.CnsClusterFlavor(os.Getenv(EnvClusterFlavor))
	if strings.TrimSpace(string(clusterFlavor)) == "" {
		clusterFlavor = cnstypes.CnsClusterFlavorVanilla
	}
	if clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		// Config path for Guest Cluster.
		cfgPath = os.Getenv(EnvGCConfig)
		if cfgPath == "" {
			cfgPath = DefaultGCConfigPath
		}
	} else {
		// Config path for SuperVisor and Vanilla Cluster.
		cfgPath = os.Getenv(EnvVSphereCSIConfig)
		if cfgPath == "" {
			cfgPath = DefaultCloudConfigPath
		}
	}

	return cfgPath
}

// GetSessionUserAgent returns clusterwise unique useragent
func GetSessionUserAgent(ctx context.Context) (string, error) {
	log := logger.GetLogger(ctx)
	clusterFlavor, err := GetClusterFlavor(ctx)
	if err != nil {
		log.Errorf("failed retrieving cluster flavor. Error: %+v", err)
		return "", err
	}
	cfg, err := GetConfig(ctx)
	if err != nil {
		log.Errorf("failed to read config. Error: %+v", err)
		return "", err
	}
	useragent := "k8s-csi-useragent"
	if clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		if cfg.Global.ClusterID != "" {
			useragent = useragent + "-" + cfg.Global.ClusterID
		} else {
			useragent = useragent + "-" + GeneratedVanillaClusterID
		}
	} else if clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		if cfg.Global.SupervisorID != "" {
			useragent = useragent + "-" + cfg.Global.SupervisorID
		}
	}
	return useragent, nil
}

// redactedValue is the fixed placeholder written in place of sensitive fields. It is deliberately
// independent of the secret's length so that logs do not reveal how long a credential is.
const redactedValue = "****"

// String returns a string representation of VirtualCenterConfig with sensitive fields redacted
func (vc VirtualCenterConfig) String() string {
	val := reflect.ValueOf(vc)
	typ := val.Type()

	var fields []string
	for i := 0; i < val.NumField(); i++ {
		field := typ.Field(i)
		value := val.Field(i)

		if field.Tag.Get("sensitive") == "true" {
			// An empty credential is shown as empty, so a log can still tell an unset credential
			// (for example with a VSphereServiceAccount) from a present one. Only a value is masked.
			masked := ""
			if value.Len() > 0 {
				masked = redactedValue
			}
			fields = append(fields, fmt.Sprintf("%s:%s", field.Name, masked))
		} else {
			fields = append(fields, fmt.Sprintf("%s:%v", field.Name, value.Interface()))
		}
	}

	return fmt.Sprintf("{%s}", strings.Join(fields, " "))
}

// String returns a string representation of Config with the vCenter credentials in the Global
// section redacted, so that logging a whole Config (for example with %v or %+v) cannot leak them.
// Per-vCenter credentials live in VirtualCenterConfig, which redacts itself.
func (c Config) String() string {
	// plain has Config's fields but none of its methods, which avoids recursing into String.
	type plain Config
	if c.Global.User != "" {
		c.Global.User = redactedValue
	}
	if c.Global.Password != "" {
		c.Global.Password = redactedValue
	}
	return fmt.Sprintf("%+v", plain(c))
}

// redactConfigParseError returns err with any configuration value removed from its message.
//
// gcfg reports a value that does not fit its field's type (a bool, an int, a duration, ...) by
// quoting the value, for example: failed to parse bool `abc` at section "Global", variable
// "insecure-flag". The config file also holds the vCenter password, so a value misplaced into a
// typed field would be written to the log in clear text. Only the " at section ..." location is
// kept. Every other error is returned unchanged and so keeps its real cause: syntax errors carry a
// "line:column:" position and fixed text, "can't store data at section ..." names an unknown key,
// and I/O errors from reading the file carry the path. None of those quote a value.
func redactConfigParseError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	if !strings.Contains(msg, "failed to parse") {
		return err
	}
	if i := strings.LastIndex(msg, " at section "); i >= 0 {
		return fmt.Errorf("invalid value in config file%s", msg[i:])
	}
	return fmt.Errorf("failed to parse config file")
}

// GetCSINamespace returns the namespace in which CSI driver is installed
func GetCSINamespace() string {
	CSINamespace := os.Getenv(EnvCSINamespace)
	if CSINamespace == "" {
		CSINamespace = DefaultCSINamespace
	}
	return CSINamespace
}
