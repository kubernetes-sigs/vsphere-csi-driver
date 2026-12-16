/*
Copyright 2024 The Kubernetes Authors.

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

package persistentvolumeclaim

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	byokv1 "github.com/vmware-tanzu/vm-operator/external/byok/api/v1alpha1"
	cnstypes "github.com/vmware/govmomi/cns/types"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/volume"
	csicommon "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	ctrlcommoon "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/byokoperator/controller/common"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

const (
	// eventSourceComponent is the component events from this controller are reported under.
	eventSourceComponent = "vsphere-csi-byok-operator"
	// eventReasonEncryptionClassNotApplied is the reason of the event recorded on a PVC whose
	// encryption-class annotation has no effect because the volume's storage policy does not
	// encrypt.
	eventReasonEncryptionClassNotApplied = "EncryptionClassNotApplied"
)

func AddToManager(ctx context.Context, mgr manager.Manager, opts ctrlcommoon.Options) error {
	var (
		controlledType     = &corev1.PersistentVolumeClaim{}
		controlledTypeName = reflect.TypeOf(controlledType).Elem().Name()
	)

	k8sClient, err := k8s.NewClient(ctx)
	if err != nil {
		return fmt.Errorf("failed to create Kubernetes client: %w", err)
	}
	eventBroadcaster := record.NewBroadcaster()
	eventBroadcaster.StartRecordingToSink(
		&typedcorev1.EventSinkImpl{Interface: k8sClient.CoreV1().Events("")})

	r := &reconciler{
		Client:        mgr.GetClient(),
		logger:        logger.GetLoggerWithNoContext().Named("controllers").Named(controlledTypeName),
		cryptoClient:  opts.CryptoClient,
		volumeManager: opts.VolumeManager,
		recorder: eventBroadcaster.NewRecorder(mgr.GetScheme(),
			corev1.EventSource{Component: eventSourceComponent}),
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.PersistentVolumeClaim{}).
		Watches(&byokv1.EncryptionClass{},
			handler.EnqueueRequestsFromMapFunc(
				EncryptionClassToPersistentVolumeClaimMapper(ctx, r.Client),
			)).
		Complete(r)
}

type reconciler struct {
	client.Client
	logger        *zap.SugaredLogger
	cryptoClient  crypto.Client
	volumeManager volume.Manager
	// recorder records events on PVCs. It may be nil, in which case no events are recorded.
	recorder record.EventRecorder
}

func (r *reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	obj := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, req.NamespacedName, obj); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !obj.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	return ctrl.Result{}, r.reconcileNormal(ctx, obj)
}

func (r *reconciler) reconcileNormal(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	if pvc.Spec.VolumeName == "" || pvc.Spec.StorageClassName == nil {
		return nil
	}

	// While a VAC change is Pending or InProgress, neither the StorageClass's nor any VAC's
	// policy is reliably the volume's policy (e.g. CNS ReconfigPolicy may already have applied
	// the new one), so re-keying now could revert it. The status update that marks the VAC effective
	// triggers another reconcile, which re-keys if needed using the VAC's policy.
	// This only covers detached volumes, attached ones are encrypted by VM Operator.
	if r.isVACChangePending(ctx, pvc) {
		r.logger.Infof("Skipping encryption for PVC %s/%s until VolumeAttributesClass %s takes effect",
			pvc.Namespace, pvc.Name, *pvc.Spec.VolumeAttributesClassName)
		return nil
	}

	encrypted, profileID, err := r.isEncryptedStoragePolicyForPVC(ctx, pvc)
	if err != nil {
		return err
	} else if !encrypted {
		r.recordEncryptionClassNotApplied(pvc)
		return nil
	}

	encClass, err := r.findEncryptionClass(ctx, pvc)
	if err != nil {
		return err
	} else if encClass == nil {
		return nil
	}

	// Check if PVC is attached to a VM using PVC-local signals (annotation/finalizer).
	if isAttached, detail := r.isPVCAttachedToVM(pvc); isAttached {
		// PVC is attached to a VM - skip encryption and defer to VM Operator
		r.logger.Infof("Skipping encryption for PVC %s/%s as it is attached to a VirtualMachine %s. "+
			"Deferring to VM Operator which will aggregate all PVCs and VM encryption changes "+
			"and issue atomic reconfig API call to vCenter. EncryptionClass: %s, KeyProvider: %s, KeyID: %s",
			pvc.Namespace, pvc.Name, detail, encClass.Name, encClass.Spec.KeyProvider, encClass.Spec.KeyID)
		return nil
	}

	volumeID, err := r.findVolume(ctx, pvc)
	if err != nil {
		return err
	} else if volumeID == "" {
		r.logger.Infof("Volume %s not found for PVC %s/%s", pvc.Spec.VolumeName, pvc.Namespace, pvc.Name)
		return nil
	}

	existingKeyID, err := csicommon.QueryVolumeCryptoKeyByID(ctx, r.volumeManager, volumeID)
	if err != nil {
		return err
	}

	newKeyID := vimtypes.CryptoKeyId{
		KeyId: encClass.Spec.KeyID,
		ProviderId: &vimtypes.KeyProviderId{
			Id: encClass.Spec.KeyProvider,
		},
	}

	// An EncryptionClass with no keyID asks for a key generated from its provider, so any
	// existing key from that provider satisfies it. Comparing KeyIds here would never match
	// and would shallow-recrypt the volume to a freshly generated key on every reconcile.
	if existingKeyID != nil && existingKeyID.ProviderId != nil &&
		existingKeyID.ProviderId.Id == newKeyID.ProviderId.Id &&
		(newKeyID.KeyId == "" || existingKeyID.KeyId == newKeyID.KeyId) {
		return nil
	}

	var cryptoSpec vimtypes.BaseCryptoSpec
	if existingKeyID != nil {
		cryptoSpec = &vimtypes.CryptoSpecShallowRecrypt{NewKeyId: newKeyID}
	} else {
		cryptoSpec = &vimtypes.CryptoSpecEncrypt{CryptoKeyId: newKeyID}
	}

	updateSpec := &cnstypes.CnsVolumeCryptoUpdateSpec{
		VolumeId: cnstypes.CnsVolumeId{
			Id: volumeID,
		},
		Profile: []vimtypes.BaseVirtualMachineProfileSpec{
			&vimtypes.VirtualMachineDefinedProfileSpec{
				ProfileId: profileID,
			},
		},
		DisksCrypto: &vimtypes.DiskCryptoSpec{
			Crypto: cryptoSpec,
		},
	}

	return r.volumeManager.UpdateVolumeCrypto(ctx, updateSpec)
}

// recordEncryptionClassNotApplied records an event on a PVC that has the encryption-class
// annotation while the storage policy backing its volume does not encrypt, so that the
// annotation having no effect is visible to the user. This is a valid state: the annotation
// can be set ahead of a change to an encryption storage policy, and it is also what is left
// when such a change is rejected as Infeasible.
func (r *reconciler) recordEncryptionClassNotApplied(pvc *corev1.PersistentVolumeClaim) {
	encClassName := crypto.GetEncryptionClassNameForPVC(pvc)
	if encClassName == "" || r.recorder == nil {
		return
	}

	r.recorder.Eventf(pvc, corev1.EventTypeNormal, eventReasonEncryptionClassNotApplied,
		"EncryptionClass %q from annotation %s is not applied: the storage policy of the volume "+
			"does not support encryption. It is applied once the volume is on an encryption storage policy",
		encClassName, crypto.PVCEncryptionClassAnnotationName)
}

// isVACChangePending reports whether the PVC requests a VolumeAttributesClass that has not
// yet taken effect and whose change is not settled: the resizer hasn't picked it up yet, or
// reports it Pending or InProgress. A change rejected as Infeasible is settled. Only applies
// when VAC-based storage-policy mutability is enabled; otherwise the VAC never drives the
// volume's policy and must not block encryption.
func (r *reconciler) isVACChangePending(ctx context.Context, pvc *corev1.PersistentVolumeClaim) bool {
	if pvc.Spec.VolumeAttributesClassName == nil ||
		*pvc.Spec.VolumeAttributesClassName == "" ||
		!commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, csicommon.VMPVCStoragePolicyMutability) ||
		crypto.IsVACPolicyEffective(pvc) {
		return false
	}

	// Infeasible means the change to this VAC was rejected, so the volume keeps its previous
	// policy. The external-resizer only retries it from its slow-retry queue (see
	// ControllerModifyVolume), so treat it as settled rather than blocking encryption
	// indefinitely; if a retry does go through, the status leaves Infeasible and the change is
	// pending again. An Infeasible status for an earlier VAC is not settled: the VAC has since
	// been edited and the new change hasn't started yet.
	modifyStatus := pvc.Status.ModifyVolumeStatus
	return modifyStatus == nil ||
		modifyStatus.Status != corev1.PersistentVolumeClaimModifyVolumeInfeasible ||
		modifyStatus.TargetVolumeAttributesClassName != *pvc.Spec.VolumeAttributesClassName
}

// isEncryptedStoragePolicyForPVC determines whether the storage policy currently backing
// the PVC's volume supports encryption. See crypto.IsEncryptedStoragePolicyForPVC.
// Callers must not invoke this while a VAC change is Pending or InProgress, since no policy
// (StorageClass or VAC) is reliably the volume's then; see isVACChangePending.
func (r *reconciler) isEncryptedStoragePolicyForPVC(
	ctx context.Context,
	pvc *corev1.PersistentVolumeClaim,
) (bool, string, error) {
	// VAC-based storage-policy mutability is gated behind this capability; when it's disabled,
	// keep the pre-existing StorageClass-only behavior intact rather than assuming VAC support.
	// The capability is only consulted for PVCs that have a VAC set.
	vacPolicyMutabilityEnabled := pvc.Spec.VolumeAttributesClassName != nil &&
		commonco.ContainerOrchestratorUtility.IsFSSEnabled(ctx, csicommon.VMPVCStoragePolicyMutability)

	encrypted, profileID, _, err := crypto.IsEncryptedStoragePolicyForPVC(
		ctx, r.cryptoClient, r.Client, pvc, vacPolicyMutabilityEnabled)
	// A missing VolumeAttributesClass means there is no policy to encrypt against yet.
	return encrypted, profileID, client.IgnoreNotFound(err)
}

func (r *reconciler) findEncryptionClass(
	ctx context.Context,
	pvc *corev1.PersistentVolumeClaim,
) (*byokv1.EncryptionClass, error) {
	encClassName := crypto.GetEncryptionClassNameForPVC(pvc)
	if encClassName == "" {
		return nil, nil
	}

	encClass, err := r.cryptoClient.GetEncryptionClass(ctx, encClassName, pvc.Namespace)
	if err != nil {
		return nil, client.IgnoreNotFound(err)
	}

	return encClass, nil
}

func (r *reconciler) findVolume(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (string, error) {
	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, pv); err != nil {
		r.logger.Errorf("Failed to get PV %s for PVC %s/%s: %v", pvc.Spec.VolumeName,
			pvc.Namespace, pvc.Name, err)
		return "", err
	}

	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csicommon.VSphereCSIDriverName {
		r.logger.Errorf("PV %s for PVC %s is not a vSphere CSI volume", pv.Name, pvc.Name)
		return "", fmt.Errorf("PV %s for PVC %s is not a vSphere CSI volume", pv.Name, pvc.Name)
	}

	volumeID := pv.Spec.CSI.VolumeHandle
	if strings.HasPrefix(volumeID, "file:") {
		r.logger.Infof("Volume %s for PVC %s is a file volume. Skipping encryption.", volumeID, pvc.Name)
		return "", nil
	}

	return volumeID, nil
}

// isPVCAttachedToVM reports whether the PVC is attached to a VM (and thus encryption must be
// deferred to VM Operator). It relies on two CSI-maintained signals already present on the
// PVC object, so it needs no VirtualMachine API access (no listing, no informer):
//
//   - the cnsoperatortypes.UsedByVMAnnotationPrefix annotation (cns.vmware.com/usedby-vm-<uuid>),
//     written by the CnsNodeVMBatchAttachment controller on attach and removed on detach; and
//   - the cns.vmware.com/pvc-protection finalizer (CNSPvcFinalizer), added by both the batch
//     and the legacy single CnsNodeVMAttachment attach paths (and by cnsfileaccessconfig for
//     file volumes, which are not encryptable anyway) and removed on detach.
//
// The annotation is only written when SharedDiskFss/batch attach is enabled; the finalizer
// covers the legacy attach path and any pre-upgrade attachments that lack the annotation.
//
// Returns (isAttached, detail) where detail is a short human-readable identifier for logging.
func (r *reconciler) isPVCAttachedToVM(pvc *corev1.PersistentVolumeClaim) (bool, string) {
	for key := range pvc.Annotations {
		if strings.HasPrefix(key, cnsoperatortypes.UsedByVMAnnotationPrefix) {
			return true, "(VM instance UUID " + strings.TrimPrefix(key, cnsoperatortypes.UsedByVMAnnotationPrefix) + ")"
		}
	}

	if controllerutil.ContainsFinalizer(pvc, cnsoperatortypes.CNSPvcFinalizer) {
		return true, "(per " + cnsoperatortypes.CNSPvcFinalizer + " finalizer)"
	}

	return false, ""
}
