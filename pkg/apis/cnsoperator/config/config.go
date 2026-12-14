package config

import "embed"

//go:embed cns.vmware.com_cnsnodevmattachments.yaml
var EmbedCnsNodeVmAttachmentCRFile embed.FS

const EmbedCnsNodeVmAttachmentCRFileName = "cns.vmware.com_cnsnodevmattachments.yaml"

//go:embed cns.vmware.com_cnsnodevmbatchattachments.yaml
var EmbedCnsNodeVMBatchAttachmentCRFile embed.FS

const EmbedCnsNodeVmABatchttachmentCRFileName = "cns.vmware.com_cnsnodevmbatchattachments.yaml"

//go:embed cns.vmware.com_cnsvolumemetadata.yaml
var EmbedCnsVolumeMetadataCRFile embed.FS

const EmbedCnsVolumeMetadataCRFileName = "cns.vmware.com_cnsvolumemetadata.yaml"

//go:embed cnsfileaccessconfig_crd.yaml
var EmbedCnsFileAccessConfigCRFile embed.FS

const EmbedCnsFileAccessConfigCRFileName = "cnsfileaccessconfig_crd.yaml"

//go:embed cnsregistervolume_crd.yaml
var EmbedCnsRegisterVolumeCRFile embed.FS

const EmbedCnsRegisterVolumeCRFileName = "cnsregistervolume_crd.yaml"

//go:embed cnsunregistervolume_crd.yaml
var EmbedCnsUnregisterVolumeCRFile embed.FS

const EmbedCnsUnregisterVolumeCRFileName = "cnsunregistervolume_crd.yaml"

//go:embed cns.vmware.com_storagepolicyquotas.yaml
var EmbedStoragePolicyQuotaCRFile embed.FS

const EmbedStoragePolicyQuotaCRFileName = "cns.vmware.com_storagepolicyquotas.yaml"

//go:embed cns.vmware.com_storagepolicyusages.yaml
var EmbedStoragePolicyUsageCRFile embed.FS

const EmbedStoragePolicyUsageCRFileName = "cns.vmware.com_storagepolicyusages.yaml"

//go:embed cns.vmware.com_clusterstoragepolicyinfos.yaml
var EmbedClusterStoragePolicyInfoCRFile embed.FS

const EmbedClusterStoragePolicyInfoCRFileName = "cns.vmware.com_clusterstoragepolicyinfos.yaml"

//go:embed cns.vmware.com_infrastoragepolicyinfos.yaml
var EmbedInfraStoragePolicyInfoCRFile embed.FS

const EmbedInfraStoragePolicyInfoCRFileName = "cns.vmware.com_infrastoragepolicyinfos.yaml"

//go:embed cns.vmware.com_storagepolicyinfos.yaml
var EmbedStoragePolicyInfoCRFile embed.FS

const EmbedStoragePolicyInfoCRFileName = "cns.vmware.com_storagepolicyinfos.yaml"

//go:embed cns.vmware.com_vksregistervolumes.yaml
var EmbedVKSRegisterVolumeCRFile embed.FS

const EmbedVKSRegisterVolumeCRFileName = "cns.vmware.com_vksregistervolumes.yaml"

//go:embed cns.vmware.com_vksstoragepolicyinfos.yaml
var EmbedVKSStoragePolicyInfoCRFile embed.FS

const EmbedVKSStoragePolicyInfoCRFileName = "cns.vmware.com_vksstoragepolicyinfos.yaml"

//go:embed cns.vmware.com_cnsvolumepolicysyncs.yaml
var EmbedCnsVolumePolicySyncCRFile embed.FS

const EmbedCnsVolumePolicySyncCRFileName = "cns.vmware.com_cnsvolumepolicysyncs.yaml"

//go:embed cns.vmware.com_cnsvolumepolicysyncitems.yaml
var EmbedCnsVolumePolicySyncItemCRFile embed.FS

const EmbedCnsVolumePolicySyncItemCRFileName = "cns.vmware.com_cnsvolumepolicysyncitems.yaml"
