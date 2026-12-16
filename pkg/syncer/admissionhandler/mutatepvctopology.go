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

package admissionhandler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// sourceBackingHost returns the physical host that a restore or clone of sourcePVC must be
// pinned to, or "" when HostLocalStorage + PodVM v2 is not applicable.
//
// With HostLocalStorage + PodVM v2 the source PV carries zone-only Supervisor affinity, so the
// physical host cannot be recovered from its topology (a kubernetes.io/hostname would name a
// Supervisor Node, which may be a VirtualNode covering a whole cluster). The cns.vmware.com/esxi-host-moid
// annotation on the source PVC is the only reliable source of locality.
func (h *CSISupervisorMutationWebhook) sourceBackingHost(ctx context.Context,
	sourcePVC *corev1.PersistentVolumeClaim) string {
	host := sourcePVC.Annotations[common.AnnESXiHostMoID]
	if host == "" || !commonco.IsHostLocalStorageAndPodVMV2Enabled(ctx, h.coCommonInterface) {
		return ""
	}
	return host
}

// mutateHostLocalRestoreTopology sets the requested topology of newPVC, restored or linked-cloned
// from host-local sourcePVC backed by sourceHost, under HostLocalStorage + PodVM v2. It reports
// whether newPVC was mutated; a non-nil response must be returned to the caller as-is.
//
// Source-copy access and final target accessibility are separate: the WCP controller pins the
// copy itself to the source's backing host. Only a host-local target (a linked clone, which CNS
// places on the source datastore, or a restore into a host-local class) must also live on that
// host. A shared target stays zone-scoped so it does not inherit a permanent physical-host pin.
// See restoreRequestedTopology for how existing alternatives are filtered (never flattened).
func (h *CSISupervisorMutationWebhook) mutateHostLocalRestoreTopology(ctx context.Context,
	newPVC, sourcePVC *corev1.PersistentVolumeClaim, sourceAccessibility, sourceHost string,
	isLinkedCloneReq bool) (bool, *admission.Response) {
	log := logger.GetLogger(ctx)
	targetHostLocal := isLinkedCloneReq
	if !targetHostLocal {
		var err error
		targetHostLocal, err = isTargetPVCHostLocal(ctx, newPVC)
		if err != nil {
			resp := admission.Errored(http.StatusInternalServerError, fmt.Errorf(
				"failed to determine whether PVC %s/%s uses a host-local policy: %w",
				newPVC.Namespace, newPVC.Name, err))
			return false, &resp
		}
	}
	pinHost := ""
	if targetHostLocal {
		pinHost = sourceHost
	}
	log.Infof("PVC %s/%s restores from host-local source PVC %s/%s on host %q, host-local target: %t",
		newPVC.Namespace, newPVC.Name, sourcePVC.Namespace, sourcePVC.Name, sourceHost, targetHostLocal)

	requested, hasRequested := newPVC.Annotations[common.AnnGuestClusterRequestedTopology]
	topology, mutated, err := restoreRequestedTopology(requested, hasRequested, sourceAccessibility, pinHost)
	if err != nil {
		resp := admission.Denied(err.Error())
		return false, &resp
	}
	if !mutated {
		return false, nil
	}
	if newPVC.Annotations == nil {
		newPVC.Annotations = make(map[string]string)
	}
	newPVC.Annotations[common.AnnGuestClusterRequestedTopology] = topology
	return true, nil
}

// isTargetPVCHostLocal reports whether the PVC's StorageClass uses a host-local policy. Only the
// StorageClass is consulted, matching the external-provisioner, which forwards hostLocalPolicy and
// the host-local-topology parameter to CreateVolume based on the StorageClass alone.
//
// It is only called for a PVC restored or cloned from a snapshot of a host-local source, so
// statically provisioned PVCs (bound to an existing PV, nothing copied) never reach it.
//
// How each StorageClass case is handled:
//   - host-local StorageClass: true, the target is pinned to the source host.
//   - shared StorageClass: false, the target stays zone-only.
//   - storageClassName unset: the DefaultStorageClass admission plugin has already filled in the
//     default class (if any) before this webhook runs; unset still means no class, so false.
//   - storageClassName "": static binding to an existing PV, no restore happens, so false.
//   - StorageClass named but not found: false, and the request is allowed. Kubernetes lets a PVC
//     wait for its class (e.g. a storage policy assigned to the namespace later), and denying
//     would break that. If the class later turns out to be host-local, the volume itself is still
//     placed on the source host (the WCP controller narrows the restore to it, see
//     narrowToSnapshotSourceHost); only the consumer VM's placement hint is zone-only instead of
//     host-pinned. This is rare, and the cost is less precise VM placement, not a failed restore.
//   - any other API error: returned, so the webhook fails the request and it can be retried,
//     since the answer is unknown.
var isTargetPVCHostLocal = func(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (bool, error) {
	kubeClient, err := newK8sClient(ctx)
	if err != nil {
		return false, err
	}
	if name := pvc.Spec.StorageClassName; name != nil && *name != "" {
		sc, err := kubeClient.StorageV1().StorageClasses().Get(ctx, *name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		return isStorageClassHostLocal(sc), nil
	}
	return false, nil
}

// restoreRequestedTopology computes the requested topology of a PVC restored or cloned from a
// snapshot whose source PVC is accessible from sourceAccessible.
//
// requested is the PVC's existing csi.vsphere.volume-requested-topology, if hasRequested. The
// result is the annotation value to set, and whether it differs from requested. Any error means
// the request must be denied: either annotation failed to parse, or no requested alternative is
// reachable from the source. This matches the zone-only path in mutateNewPVC, which also denies
// annotation parse failures.
//
// When pinHost is "" (no host transport, or a shared target), the target's final
// accessibility is zone-scoped:
//   - without a requested topology the source accessibility is copied as-is;
//   - otherwise requested alternatives are filtered to the source's zones. Each surviving
//     alternative is kept whole, so a zone + host pair or a zone-only alternative is never
//     flattened or widened.
//
// When pinHost is set, the target is host-local and must live on the source's backing host,
// so the topology.csi.vmware.com/host transport carries that physical host:
//   - without a requested topology every source zone becomes {zone, host: pinHost};
//   - a zone-only alternative in a source zone is narrowed to {zone, host: pinHost};
//   - a host alternative is kept only if it names pinHost;
//   - a kubernetes.io/hostname alternative names a Supervisor Node, which may own pinHost
//     (a VirtualNode spans its cluster), so it is kept for CreateVolume to resolve.
func restoreRequestedTopology(requested string, hasRequested bool, sourceAccessible string,
	pinHost string) (string, bool, error) {
	var source []map[string]string
	if err := json.Unmarshal([]byte(sourceAccessible), &source); err != nil {
		return "", false, fmt.Errorf("failed to parse %s. err: %w", common.AnnVolumeAccessibleTopology, err)
	}
	accessibleZones := segmentZones(source)

	if pinHost != "" && len(accessibleZones) == 0 {
		return "", false, fmt.Errorf("host-local source %s %s has no accessible zone",
			common.AnnVolumeAccessibleTopology, sourceAccessible)
	}

	if !hasRequested {
		if pinHost == "" {
			return sourceAccessible, true, nil
		}
		segments := make([]map[string]string, 0, len(accessibleZones))
		for _, zone := range slices.Sorted(maps.Keys(accessibleZones)) {
			segments = append(segments, map[string]string{
				corev1.LabelTopologyZone:             zone,
				common.GuestClusterTopologyLabelHost: pinHost,
			})
		}
		out, err := marshalSegments(segments)
		return out, err == nil, err
	}

	var requestedSegments []map[string]string
	if err := json.Unmarshal([]byte(requested), &requestedSegments); err != nil {
		return "", false, fmt.Errorf("failed to parse %s. err: %w", common.AnnGuestClusterRequestedTopology, err)
	}
	if pinHost == "" && (len(segmentZones(requestedSegments)) == 0 || len(accessibleZones) == 0) {
		// Topology annotations may legitimately carry only non-zone segments. There is no zone
		// constraint to compare in that case, so leave the request alone rather than denying it.
		return requested, false, nil
	}

	filtered := make([]map[string]string, 0, len(requestedSegments))
	changed := false
	for _, segment := range requestedSegments {
		kept := permittedSegment(segment, accessibleZones, pinHost)
		if kept == nil {
			changed = true
			continue
		}
		if !maps.Equal(kept, segment) {
			changed = true
		}
		if slices.ContainsFunc(filtered, func(s map[string]string) bool { return maps.Equal(s, kept) }) {
			changed = true
			continue
		}
		filtered = append(filtered, kept)
	}
	if len(filtered) == 0 {
		msg := fmt.Sprintf("expected accessibility requirement to overlap with the source snapshot's "+
			"accessible zones: %s but got %s, volumes restored from a snapshot must request a zone where "+
			"the source snapshot is accessible, if unset, it will be automatically chosen",
			sourceAccessible, requested)
		if pinHost != "" {
			msg = fmt.Sprintf("expected accessibility requirement to include the source snapshot's backing "+
				"host %s in its accessible zones: %s but got %s, host-local volumes restored or cloned from "+
				"a host-local snapshot must stay on the source host, if unset, it will be automatically chosen",
				pinHost, sourceAccessible, requested)
		}
		return "", false, errors.New(msg)
	}
	if !changed {
		return requested, false, nil
	}
	out, err := marshalSegments(filtered)
	return out, err == nil, err
}

// permittedSegment returns the requested alternative restricted to what the source permits, or
// nil if the alternative cannot be satisfied. It never removes a host constraint.
func permittedSegment(segment map[string]string, accessibleZones map[string]bool,
	pinHost string) map[string]string {
	if !accessibleZones[segment[corev1.LabelTopologyZone]] {
		return nil
	}
	if pinHost == "" {
		return segment
	}
	if host, ok := segment[common.GuestClusterTopologyLabelHost]; ok {
		if host != pinHost {
			return nil
		}
		return segment
	}
	if _, ok := segment[corev1.LabelHostname]; ok {
		return segment
	}
	if len(segment) == 1 {
		return map[string]string{
			corev1.LabelTopologyZone:             segment[corev1.LabelTopologyZone],
			common.GuestClusterTopologyLabelHost: pinHost,
		}
	}
	// Unknown keys: keep the alternative untouched; CreateVolume rejects keys it cannot honor.
	return segment
}

func segmentZones(segments []map[string]string) map[string]bool {
	zones := make(map[string]bool)
	for _, segment := range segments {
		if zone := segment[corev1.LabelTopologyZone]; zone != "" {
			zones[zone] = true
		}
	}
	return zones
}

func marshalSegments(segments []map[string]string) (string, error) {
	raw, err := json.Marshal(segments)
	if err != nil {
		return "", fmt.Errorf("failed to construct %s. err: %w", common.AnnGuestClusterRequestedTopology, err)
	}
	return string(raw), nil
}
