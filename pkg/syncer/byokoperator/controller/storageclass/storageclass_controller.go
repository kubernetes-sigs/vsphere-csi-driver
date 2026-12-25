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

package storageclass

import (
	"context"
	"fmt"
	"reflect"

	"go.uber.org/zap"
	storagev1 "k8s.io/api/storage/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	ctrlcommoon "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/byokoperator/controller/common"
)

func AddToManager(ctx context.Context, mgr manager.Manager, opts ctrlcommoon.Options) error {
	var (
		controlledType     = &storagev1.StorageClass{}
		controlledTypeName = reflect.TypeOf(controlledType).Elem().Name()
	)

	if opts.GetVirtualCenter == nil {
		return fmt.Errorf("the %s controller needs Options.GetVirtualCenter", controlledTypeName)
	}

	r := &reconciler{
		Client:       mgr.GetClient(),
		logger:       logger.GetLoggerWithNoContext().Named("controllers").Named(controlledTypeName),
		getVC:        opts.GetVirtualCenter,
		cryptoClient: opts.CryptoClient,
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&storagev1.StorageClass{}, builder.WithPredicates(storagePolicyChanged())).
		Complete(r)
}

// storagePolicyChanged lets create, delete and generic events through, and update events only when
// the storage policy the StorageClass refers to changed. Encryption support is derived solely from
// that policy, so reconciling on other updates (annotations written by other controllers, status
// churn) only costs a ConfigMap read and a PBM call per event (UBMCNS-2939).
// A changed UID is also let through: a StorageClass deleted and recreated while the watch was
// disconnected arrives as a single update, and the encrypted mark is tied to the UID.
// Periodic resyncs are also let through. They look like an update where the object did not change
// (same ResourceVersion) and are the only periodic re-check of the policy's encryption support in
// vCenter, which can change without any StorageClass change.
func storagePolicyChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSC, okOld := e.ObjectOld.(*storagev1.StorageClass)
			newSC, okNew := e.ObjectNew.(*storagev1.StorageClass)
			if !okOld || !okNew {
				return true
			}
			if oldSC.ResourceVersion == newSC.ResourceVersion {
				return true
			}
			return oldSC.UID != newSC.UID ||
				crypto.GetStoragePolicyID(oldSC) != crypto.GetStoragePolicyID(newSC)
		},
	}
}

type reconciler struct {
	client.Client
	logger       *zap.SugaredLogger
	getVC        func(ctx context.Context) (*vsphere.VirtualCenter, error)
	cryptoClient crypto.Client
}

func (r *reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	obj := &storagev1.StorageClass{}
	if err := r.Get(ctx, req.NamespacedName, obj); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !obj.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	return ctrl.Result{}, r.reconcileNormal(ctx, obj)
}

func (r *reconciler) reconcileNormal(ctx context.Context, obj *storagev1.StorageClass) error {
	policyID := crypto.GetStoragePolicyID(obj)
	if policyID == "" {
		return nil
	}

	// Get the instance on each reconcile: a reload replaces it and logs the previous one out, and connecting
	// that one would open a session nothing logs out.
	vc, err := r.getVC(ctx)
	if err != nil {
		return fmt.Errorf("failed to get VirtualCenter: %w", err)
	}
	// Use the client ConnectPbmClient returns, not vc.PbmClient: a reload logs the instance out and clears that
	// field.
	pbmClient, err := vc.ConnectPbmClient(ctx)
	if err != nil {
		return fmt.Errorf("failed to connect VirtualCenter: %w", err)
	}

	ok, err := pbmClient.SupportsEncryption(ctx, policyID)
	if err != nil {
		return err
	}

	r.logger.Debugf("Marking the storage class %s as encryption-enabled: %v", obj.Name, ok)

	return r.cryptoClient.MarkEncryptedStorageClass(ctx, obj, ok)
}
