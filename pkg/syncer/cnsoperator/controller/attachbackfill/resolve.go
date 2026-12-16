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

package attachbackfill

import (
	"context"
	"errors"
	"fmt"

	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	legacyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmattachment/v1alpha1"
	batchv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsnodevmbatchattachment/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/attachintent"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/pvclock"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

// Outcome is the result of resolving one PVC.
type Outcome int

const (
	// OutcomeSynced means the PVC was converted and marked as synced.
	OutcomeSynced Outcome = iota
	// OutcomeAlreadySynced means the PVC was already marked as synced, so nothing was written.
	OutcomeAlreadySynced
	// OutcomeRequeue means the PVC is in a transient state, such as a detach in progress. Nothing was
	// written and the caller must resolve the PVC again later.
	OutcomeRequeue
	// OutcomePVCGone means the PVC no longer exists, so there is nothing to convert.
	OutcomePVCGone
)

func (o Outcome) String() string {
	switch o {
	case OutcomeSynced:
		return "Synced"
	case OutcomeAlreadySynced:
		return "AlreadySynced"
	case OutcomeRequeue:
		return "Requeue"
	case OutcomePVCGone:
		return "PVCGone"
	}
	return fmt.Sprintf("Outcome(%d)", int(o))
}

// Result is what Resolve reports for one PVC. Reason says why the PVC was not settled and is set
// only when Outcome is OutcomeRequeue.
type Result struct {
	Outcome Outcome
	Reason  string
}

// requeueError is returned from the annotation check to abort the write and ask for a requeue.
type requeueError struct {
	reason string
}

func (e *requeueError) Error() string {
	return "requeue: " + e.reason
}

// PVLookup returns the PersistentVolume with the given name. The PV of a bound PVC does not
// change, so an implementation may read it from a cache.
type PVLookup func(ctx context.Context, pvName string) (*v1.PersistentVolume, error)

// Resolver converts the existing attachments of one PVC into PVC annotations.
type Resolver struct {
	// indexReader is backed by the manager cache that has the attachment field indexes. It only
	// supplies the names of the attachment CRs, which may lag behind the API server.
	indexReader client.Reader
	// apiReader reads the attachment CRs from the API server.
	apiReader client.Reader
	// vmReader reads VirtualMachines by name.
	vmReader  client.Reader
	k8sClient kubernetes.Interface
	pvLookup  PVLookup
}

// NewResolver returns a Resolver. Every argument is required.
func NewResolver(indexReader, apiReader, vmReader client.Reader, k8sClient kubernetes.Interface,
	pvLookup PVLookup) (*Resolver, error) {
	if indexReader == nil || apiReader == nil || vmReader == nil || k8sClient == nil || pvLookup == nil {
		return nil, errors.New("the resolver needs an index reader, an API reader, a VM reader, " +
			"a Kubernetes client and a PV lookup")
	}
	return &Resolver{indexReader: indexReader, apiReader: apiReader, vmReader: vmReader,
		k8sClient: k8sClient, pvLookup: pvLookup}, nil
}

// Resolve converts the attachments of the PVC into annotations and marks the PVC as synced. It
// holds the PVC's lock, so no attach or detach of the PVC runs at the same time. The annotations
// and the synced marker are written in one conditional patch. Resolve writes nothing and returns
// an OutcomeRequeue result when an attachment is in a state that is not settled, because writing then
// could bring back a key that a detach has just removed. An error means the PVC could not be resolved
// now; the caller should retry it.
func (r *Resolver) Resolve(ctx context.Context, key types.NamespacedName) (Result, error) {
	log := logger.GetLogger(ctx)
	log.Infof("Resolving the attach state of PVC %s", key)
	unlock := pvclock.LockPVC(ctx, key.Namespace, key.Name)
	defer unlock()

	alreadySynced := false
	var decided decision
	_, err := k8s.ConditionallyPatchPVCAnnotations(ctx, r.k8sClient, key.Namespace, key.Name,
		func(ctx context.Context, pvc *v1.PersistentVolumeClaim) (k8s.PVCAnnotationPatch, error) {
			alreadySynced = false
			if pvc.Annotations[attachintent.AttachStateSyncedKey] == attachintent.AttachStateSyncedValue {
				alreadySynced = true
				return k8s.PVCAnnotationPatch{}, nil
			}
			d, err := r.decideForPVC(ctx, pvc)
			if err != nil {
				return k8s.PVCAnnotationPatch{}, err
			}
			decided = d
			return k8s.PVCAnnotationPatch{Set: d.set}, nil
		})

	var requeue *requeueError
	switch {
	case err == nil && alreadySynced:
		log.Infof("PVC %s is already marked as synced, nothing to do", key)
		return Result{Outcome: OutcomeAlreadySynced}, nil
	case err == nil:
		log.Infof("Resolved the attach state of PVC %s: wrote %d annotation(s), left alone: %v, modes: %v",
			key, len(decided.set), decided.skipped, decided.notes)
		return Result{Outcome: OutcomeSynced}, nil
	case errors.As(err, &requeue):
		log.Infof("Requeuing PVC %s, nothing written: %s", key, requeue.reason)
		return Result{Outcome: OutcomeRequeue, Reason: requeue.reason}, nil
	case apierrors.IsNotFound(err):
		log.Infof("PVC %s no longer exists, nothing to resolve", key)
		return Result{Outcome: OutcomePVCGone}, nil
	}
	log.Errorf("Failed to resolve the attach state of PVC %s: %v", key, err)
	return Result{Outcome: OutcomeRequeue, Reason: err.Error()}, err
}

// decideForPVC reads the attachment CRs and the VMs of the PVC and returns the annotations to write.
// It returns a requeueError when the attachments are not in a settled state.
func (r *Resolver) decideForPVC(ctx context.Context, pvc *v1.PersistentVolumeClaim) (decision, error) {
	log := logger.GetLogger(ctx)
	batchCRs, legacyCRs, err := r.attachmentsOf(ctx, pvc.Namespace, pvc.Name)
	if err != nil {
		return decision{}, err
	}
	log.Infof("PVC %s/%s is named by %d batch and %d legacy attachment(s)",
		pvc.Namespace, pvc.Name, len(batchCRs), len(legacyCRs))

	// The volume ID only matters when an attachment names the PVC, so a PVC that nothing names is
	// settled even if its PV is gone or is not a CSI volume.
	volumeID := ""
	if len(batchCRs)+len(legacyCRs) > 0 {
		if pvc.Spec.VolumeName == "" || pvc.Status.Phase != v1.ClaimBound {
			return decision{}, &requeueError{reason: "the PVC is not bound to a PV but an attachment names it"}
		}
		if volumeID, err = r.volumeIDOf(ctx, pvc); err != nil {
			return decision{}, err
		}
	}

	result := classify(pvc.Name, volumeID, batchCRs, legacyCRs)
	if result.requeue {
		return decision{}, &requeueError{reason: result.reason}
	}
	vms := make(map[string]vmFacts)
	for _, name := range vmNamesToRead(result.candidates) {
		facts, err := r.readVM(ctx, pvc.Namespace, name)
		if err != nil {
			return decision{}, &requeueError{reason: fmt.Sprintf("failed to read VirtualMachine %s/%s: %v",
				pvc.Namespace, name, err)}
		}
		vms[name] = facts
	}
	return decide(pvc, result.candidates, vms)
}

// volumeIDOf returns the volume handle of the PV that the PVC is bound to. A PV that cannot be
// found yet asks for a requeue, because the PV cache may be behind.
func (r *Resolver) volumeIDOf(ctx context.Context, pvc *v1.PersistentVolumeClaim) (string, error) {
	pv, err := r.pvLookup(ctx, pvc.Spec.VolumeName)
	if err != nil {
		return "", &requeueError{reason: fmt.Sprintf("failed to find PV %s of PVC %s/%s: %v",
			pvc.Spec.VolumeName, pvc.Namespace, pvc.Name, err)}
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.VolumeHandle == "" {
		return "", &requeueError{reason: fmt.Sprintf("PV %s has no CSI volume handle", pv.Name)}
	}
	return pv.Spec.CSI.VolumeHandle, nil
}

// attachmentsOf returns the attachment CRs that name the PVC. The names come from the cached
// indexes, but each CR is read again from the API server, because the cache can be behind on
// deletes and status. A CR that is gone by then is left out.
func (r *Resolver) attachmentsOf(ctx context.Context, namespace, pvcName string) (
	[]batchv1alpha1.CnsNodeVMBatchAttachment, []legacyv1alpha1.CnsNodeVmAttachment, error) {
	cachedBatch, err := ListBatchAttachmentsForPVC(ctx, r.indexReader, namespace, pvcName)
	if err != nil {
		return nil, nil, err
	}
	cachedLegacy, err := ListLegacyAttachmentsForPVC(ctx, r.indexReader, namespace, pvcName)
	if err != nil {
		return nil, nil, err
	}
	var batchCRs []batchv1alpha1.CnsNodeVMBatchAttachment
	for _, cached := range cachedBatch {
		cr := batchv1alpha1.CnsNodeVMBatchAttachment{}
		err := r.apiReader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: cached.Name}, &cr)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get CnsNodeVMBatchAttachment %s/%s: %w",
				namespace, cached.Name, err)
		}
		batchCRs = append(batchCRs, cr)
	}
	var legacyCRs []legacyv1alpha1.CnsNodeVmAttachment
	for _, cached := range cachedLegacy {
		cr := legacyv1alpha1.CnsNodeVmAttachment{}
		err := r.apiReader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: cached.Name}, &cr)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get CnsNodeVmAttachment %s/%s: %w",
				namespace, cached.Name, err)
		}
		legacyCRs = append(legacyCRs, cr)
	}
	return batchCRs, legacyCRs, nil
}

// readVM reads the VirtualMachine by name. A VM that does not exist is not an error: it is
// reported as not found, so the caller writes no VKS flag, which keeps snapshots blocked.
func (r *Resolver) readVM(ctx context.Context, namespace, name string) (vmFacts, error) {
	log := logger.GetLogger(ctx)
	vm := &vmoperatortypes.VirtualMachine{}
	err := r.vmReader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, vm)
	if apierrors.IsNotFound(err) {
		log.Infof("VirtualMachine %s/%s not found, so no VKS flag is written for it", namespace, name)
		return vmFacts{}, nil
	}
	if err != nil {
		return vmFacts{}, err
	}
	log.Infof("Read VirtualMachine %s/%s (instanceUUID %q, biosUUID %q, %d status volume(s))",
		namespace, name, vm.Status.InstanceUUID, vm.Status.BiosUUID, len(vm.Status.Volumes))
	volumes := make([]observedVolume, 0, len(vm.Status.Volumes))
	for _, v := range vm.Status.Volumes {
		volumes = append(volumes, observedVolume{Name: v.Name, DiskUUID: v.DiskUUID, DiskMode: string(v.DiskMode)})
	}
	return vmFacts{Found: true, InstanceUUID: vm.Status.InstanceUUID, BiosUUID: vm.Status.BiosUUID,
		Labels: vm.Labels, Volumes: volumes}, nil
}
