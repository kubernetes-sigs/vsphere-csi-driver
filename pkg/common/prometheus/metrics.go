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

package prometheus

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	// PrometheusBlockVolumeType represents the block volume type.
	PrometheusBlockVolumeType = "block"
	// PrometheusFileVolumeType represents the file volume type.
	PrometheusFileVolumeType = "file"
	// PrometheusUnknownVolumeType is used in situation when the volume type could not be found.
	PrometheusUnknownVolumeType = "unknown"

	// CSI operation types

	// PrometheusCreateVolumeOpType represents the CreateVolume operation.
	PrometheusCreateVolumeOpType = "create-volume"
	// PrometheusDeleteVolumeOpType represents the DeleteVolume operation.
	PrometheusDeleteVolumeOpType = "delete-volume"
	// PrometheusAttachVolumeOpType represents the AttachVolume operation.
	PrometheusAttachVolumeOpType = "attach-volume"
	// PrometheusDetachVolumeOpType represents the DetachVolume operation.
	PrometheusDetachVolumeOpType = "detach-volume"
	// PrometheusExpandVolumeOpType represents the ExpandVolume operation.
	PrometheusExpandVolumeOpType = "expand-volume"
	// PrometheusCreateSnapshotOpType represents CreateSnapshot operation.
	PrometheusCreateSnapshotOpType = "create-snapshot"
	// PrometheusDeleteSnapshotOpType represents DeleteSnapshot operation.
	PrometheusDeleteSnapshotOpType = "delete-snapshot"
	// PrometheusListSnapshotsOpType represents the ListSnapshots operation.
	PrometheusListSnapshotsOpType = "list-snapshot"
	// PrometheusListVolumeOpType represents the ListVolumes operation.
	PrometheusListVolumeOpType = "list-volume"

	// CNS operation types

	// PrometheusCnsCreateVolumeOpType represents the CreateVolume operation.
	PrometheusCnsCreateVolumeOpType = "create-volume"
	// PrometheusCnsDeleteVolumeOpType represents the DeleteVolume operation.
	PrometheusCnsDeleteVolumeOpType = "delete-volume"
	// PrometheusCnsAttachVolumeOpType represents the AttachVolume operation.
	PrometheusCnsAttachVolumeOpType = "attach-volume"
	// PrometheusCnsDetachVolumeOpType represents the DetachVolume operation.
	PrometheusCnsDetachVolumeOpType = "detach-volume"
	// PrometheusCnsBatchAttachVolumeOpType represents the BatchAttachVolume operation.
	PrometheusCnsBatchAttachVolumeOpType = "batch-volume"
	// PrometheusCnsUpdateVolumeMetadataOpType represents the UpdateVolumeMetadata operation.
	PrometheusCnsUpdateVolumeMetadataOpType = "update-volume-metadata"
	// PrometheusCnsUpdateVolumeCryptoOpType represents the UpdateVolumeCrypto operation.
	PrometheusCnsUpdateVolumeCryptoOpType = "update-volume-crypto"
	// PrometheusCnsExpandVolumeOpType represents the ExpandVolume operation.
	PrometheusCnsExpandVolumeOpType = "expand-volume"
	// PrometheusCnsQueryVolumeOpType represents the QueryVolume operation.
	PrometheusCnsQueryVolumeOpType = "query-volume"
	// PrometheusCnsQueryAllVolumeOpType represents the QueryAllVolume operation.
	PrometheusCnsQueryAllVolumeOpType = "query-all-volume"
	// PrometheusCnsQueryVolumeInfoOpType represents the QueryVolumeInfo operation.
	PrometheusCnsQueryVolumeInfoOpType = "query-volume-info"
	// PrometheusCnsSetVolumeControlFlagsOpType represents the SetVolumeControlFlags operation.
	PrometheusCnsSetVolumeControlFlagsOpType = "set-volume-control-flags"
	// PrometheusCnsClearVolumeControlFlagsOpType represents the ClearVolumeControlFlags operation.
	PrometheusCnsClearVolumeControlFlagsOpType = "clear-volume-control-flags"
	// PrometheusCnsRelocateVolumeOpType represents the RelocateVolume operation.
	PrometheusCnsRelocateVolumeOpType = "relocate-volume"
	// PrometheusCnsConfigureVolumeACLOpType represents the ConfigureVolumeAcl operation.
	PrometheusCnsConfigureVolumeACLOpType = "configure-volume-acl"
	// PrometheusQuerySnapshotsOpType represents QuerySnapshots operation.
	PrometheusQuerySnapshotsOpType = "query-snapshots"
	// PrometheusCnsCreateSnapshotOpType represents CreateSnapshot operation.
	PrometheusCnsCreateSnapshotOpType = "create-snapshot"
	// PrometheusCnsDeleteSnapshotOpType represents DeleteSnapshot operation.
	PrometheusCnsDeleteSnapshotOpType = "delete-snapshot"
	// PrometheusAccessibleVolumes represents accessible volumes.
	PrometheusAccessibleVolumes = "accessible-volumes"
	// PrometheusInaccessibleVolumes represents inaccessible volumes.
	PrometheusInaccessibleVolumes = "inaccessible-volumes"
	// PrometheusUnregisterVolumeOpType represents UnregisterVolume operation.
	PrometheusUnregisterVolumeOpType = "unregister-volume"

	// PrometheusPVMissingLabelKey is the CNS metadata label key set on a CNS
	// volume whose matching Kubernetes PV is not found during full sync.
	PrometheusPVMissingLabelKey = "pv_missing"
	// PrometheusPVMissingLabelValue is the value associated with
	// PrometheusPVMissingLabelKey when the K8s PV is missing.
	PrometheusPVMissingLabelValue = "true"

	// PrometheusPVRetainedLabelKey is the CNS metadata label key set on a CNS
	// volume whose Kubernetes PV has ReclaimPolicy=Retain and is in Released or
	// Available phase (no active PVC binding, PodVM, or VMService VM consumer).
	PrometheusPVRetainedLabelKey = "pv_retained"
	// PrometheusPVRetainedLabelValue is the value associated with
	// PrometheusPVRetainedLabelKey when the PV is retained without a consumer.
	PrometheusPVRetainedLabelValue = "true"

	// PrometheusPassStatus represents a successful API run.
	PrometheusPassStatus = "pass"
	// PrometheusFailStatus represents an unsuccessful API run.
	PrometheusFailStatus = "fail"
)

var (
	// CsiInfo is a gauge metric to observe the CSI version.
	CsiInfo = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "vsphere_csi_info",
		Help: "CSI Info",
	}, []string{"version"})

	// SyncerInfo is a gauge metric to observe the CSI version.
	SyncerInfo = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "vsphere_syncer_info",
		Help: "Syncer Info",
	}, []string{"version"})

	// CsiControlOpsHistVec is a histogram vector metric to observe various control
	// operations in CSI.
	CsiControlOpsHistVec = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "vsphere_csi_volume_ops_histogram",
		Help: "Histogram vector for CSI volume operations.",
		// Creating more buckets for operations that takes few seconds and less buckets
		// for those that are taking a long time. A CSI operation taking a long time is
		// unexpected and we don't have to be accurate(just approximation is fine).
		Buckets: []float64{2, 5, 10, 15, 20, 25, 30, 60, 120, 180},
	},
		// Possible voltype - "unknown", "block", "file"
		// Possible optype - "create-volume", "delete-volume", "attach-volume", "detach-volume", "expand-volume"
		// Possible status - "pass", "fail"
		[]string{"voltype", "optype", "status", "faulttype"})

	// CnsControlOpsHistVec is a histogram vector metric to observe various control
	// operations on CNS. Note that this captures the time taken by CNS into a bucket
	// as seen by the client(CSI in this case).
	CnsControlOpsHistVec = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "vsphere_cns_volume_ops_histogram",
		Help: "Histogram vector for CNS operations.",
		// Creating more buckets for operations that takes few seconds and less buckets
		// for those that are taking a long time. A CNS operation taking a long time is
		// unexpected and we don't have to be accurate(just approximation is fine).
		Buckets: []float64{2, 5, 10, 15, 20, 25, 30, 60, 120, 180},
	},
		// Possible optype - "create-volume", "delete-volume", "attach-volume", "detach-volume", "expand-volume", etc
		// Possible status - "pass", "fail"
		[]string{"optype", "status"})

	// VolumeHealthGaugeVec is a gauge metric to observe the number of accessible and inaccessible volumes.
	VolumeHealthGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "vsphere_volume_health_gauge",
		Help: "Gauge for total number of accessible and inaccessible volumes",
	},
		// Possible volume_health_type - "accessible-volumes", "inaccessible-volumes"
		[]string{"volume_health_type"})

	// GuestPolicySyncRetries counts retryable worker failures without per-object labels.
	GuestPolicySyncRetries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "vsphere_guest_policy_sync_retries_total",
		Help: "Guest policy sync retries by operation and failure category.",
	}, []string{"operation", "category"})

	// FullSyncOpsHistVec is a histogram vector metric to observe CSI Full Sync.
	FullSyncOpsHistVec = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "vsphere_full_sync_ops_histogram",
		Help: "Histogram vector for CSI Full Sync operations.",
		// Creating more buckets for operations that takes few seconds and less buckets
		// for those that are taking a long time. A Full Sync operation taking a long time is
		// unexpected and we don't have to be accurate(just approximation is fine).
		Buckets: []float64{2, 5, 10, 15, 20, 25, 30, 60, 120, 180},
	},
		// Possible status - "pass", "fail"
		[]string{"status"})

	RequestOpsMetric = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "vsphere_request_ops_seconds",
		Help:    "Histogram vector for individual request to vCenter",
		Buckets: []float64{2, 5, 10, 15, 20, 25, 30, 60, 120, 180},
	}, []string{"request", "client", "status"})

	// CnsVolumePVMissingGaugeVec is a gauge metric that tracks, per vCenter,
	// the number of CNS volumes whose matching Kubernetes PV was not found in
	// the most recent full-sync cycle. It is reset to the new count at the end
	// of each cycle, so it always reflects the current observation rather than
	// a cumulative tally. A non-zero value indicates volumes that have been
	// labeled with pv_missing=true on the CNS side and may need VI Admin
	// inspection (typically the result of force-deleted PVs with Retain
	// reclaim policy).
	CnsVolumePVMissingGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "vsphere_cns_volume_pv_missing",
		Help: "Number of CNS volumes whose corresponding Kubernetes PV was not found during the last full sync, per vCenter.",
	}, []string{"vc"})

	// CnsVolumePVRetainedGaugeVec is a gauge metric that tracks, per vCenter,
	// the number of CNS volumes whose Kubernetes PV has ReclaimPolicy=Retain
	// and is in Released or Available phase (no active consumer) in the most
	// recent full-sync cycle. A non-zero value indicates volumes that have been
	// labeled with pv_retained=true on the CNS side and may need VI Admin
	// attention (e.g., data cleanup or manual reclamation).
	CnsVolumePVRetainedGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "vsphere_cns_volume_pv_retained",
		Help: "Number of CNS volumes with ReclaimPolicy=Retain PVs in Released/Available phase, per vCenter.",
	}, []string{"vc"})

	// CsiCBTSessionsInFlightGauge tracks the number of CBT (SnapshotMetadata)
	// streaming sessions currently being served by the CSI driver.
	CsiCBTSessionsInFlightGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "vsphere_csi_cbt_sessions_in_flight",
		Help: "Number of CBT GetMetadataAllocated/GetMetadataDelta sessions currently in flight.",
	})

	// CsiCBTSessionsRejectedCounterVec counts CBT sessions rejected with
	// ResourceExhausted because the concurrent session limit was reached.
	CsiCBTSessionsRejectedCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "vsphere_csi_cbt_sessions_rejected_total",
		Help: "Total number of CBT sessions rejected because the concurrent session limit was reached.",
	}, []string{"method"})

	// CnsVolumeAffinityPendingGaugeVec is a gauge metric that tracks, per vCenter, the
	// number of block volumes whose PV names zones, or a host, that CNS did not return in
	// the most recent full sync. It is set before that cycle's updates are sent, so it falls to
	// zero one cycle after the backfill has caught up.
	CnsVolumeAffinityPendingGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "vsphere_cns_volume_affinity_pending",
		Help: "Number of CNS volumes whose PV names zones or a host that CNS did not return, per vCenter. " +
			"Set before each full sync sends its updates, so it falls to zero one cycle after the backfill catches up.",
	}, []string{"vc"})
)

var (
	// vksPVCPendingIndependentModeGauge is the number of PVCs attached to VKS node VMs in
	// dependent persistent mode that have not moved to independent persistent yet. Node and boot
	// disks are not counted. Users cannot force the move: a PVC moves only when it is attached
	// again. It is not built with promauto: it is registered by the first call of
	// SetVKSPVCPendingIndependentMode, so the series is absent, instead of 0, wherever the count
	// is not known (the feature is off, or the attach state of existing disks is not recorded yet).
	vksPVCPendingIndependentModeGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "vsphere_csi_vks_pvc_pending_independent_mode",
		Help: "Number of PVCs attached to VKS node VMs in dependent persistent mode that have not moved " +
			"to independent persistent yet. Node and boot disks owned by a VirtualMachine or " +
			"VSphereMachine are not counted. Users cannot force the move: a PVC moves only when " +
			"it is attached again.",
	})
	registerVKSPVCPendingIndependentMode sync.Once
)

// SetVKSPVCPendingIndependentMode publishes the number of PVCs that have not moved to independent
// persistent mode. The first call registers the metric.
func SetVKSPVCPendingIndependentMode(count int) {
	registerVKSPVCPendingIndependentMode.Do(func() {
		prometheus.MustRegister(vksPVCPendingIndependentModeGauge)
	})
	vksPVCPendingIndependentModeGauge.Set(float64(count))
}
