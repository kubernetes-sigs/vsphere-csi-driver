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

package kubernetes

import (
	"context"
	"sync"
	"time"

	snapclientset "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	"github.com/kubernetes-csi/external-snapshotter/client/v8/informers/externalversions"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/informers"
	v1 "k8s.io/client-go/informers/core/v1"
	clientset "k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	storagelistersv1 "k8s.io/client-go/listers/storage/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/sample-controller/pkg/signals"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// TransformStripManagedFields drops metadata.managedFields, which this driver never
// reads but which can dominate a cached object's size at scale.
func TransformStripManagedFields(obj interface{}) (interface{}, error) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if d.Obj == nil {
			return obj, nil
		}
		if accessor, err := meta.Accessor(d.Obj); err == nil {
			accessor.SetManagedFields(nil)
		}
		return d, nil
	}
	if accessor, err := meta.Accessor(obj); err == nil {
		accessor.SetManagedFields(nil)
	}
	return obj, nil
}

const (
	// resyncPeriodConfigMapInformer is the time interval between each resync
	// operation for the configmap informer.
	//
	// Whenever there is a update on the configmap, we do get a callback to the
	// handler immediately. However, if for some reason update was missed, we
	// need to set a resync interval for resync check operations that happens
	// as part of NewFilteredConfigMapInformer(). Since we do not anticipate
	// frequent changes to the configmaps, the resync interval is set to 30 min.
	resyncPeriodConfigMapInformer = 30 * time.Minute
)

var (
	informerManagerInstance *InformerManager = nil
	informerInstanceLock                     = &sync.Mutex{}
)

func noResyncPeriodFunc() time.Duration {
	return 0
}

// NewInformerFromFactory creates a new InformerManager with the provided factory.
// This is primarily used for testing to avoid singleton behavior.
func NewInformerFromFactory(
	ctx context.Context,
	client clientset.Interface,
	factory informers.SharedInformerFactory,
) *InformerManager {
	return &InformerManager{
		client:          client,
		stopCh:          ctx.Done(),
		informerFactory: factory,
	}
}

// NewInformer creates a new K8S client based on a service account.
// NOTE: This function expects caller function to pass appropriate client
// as per config to be created Informer for.
// This function creates shared informer factory against the client provided.
func NewInformer(ctx context.Context, client clientset.Interface) *InformerManager {
	log := logger.GetLogger(ctx)

	if informerManagerInstance != nil {
		return informerManagerInstance
	}

	informerInstanceLock.Lock()
	defer informerInstanceLock.Unlock()

	if informerManagerInstance != nil {
		return informerManagerInstance
	}

	informerManagerInstance = &InformerManager{
		client:          client,
		stopCh:          signals.SetupSignalHandler().Done(),
		informerFactory: informers.NewSharedInformerFactory(client, noResyncPeriodFunc()),
	}

	log.Info("Created new informer factory")
	return informerManagerInstance
}

// AddNodeListener hooks up add, update, delete callbacks.
func (im *InformerManager) AddNodeListener(ctx context.Context, add func(obj interface{}),
	update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	if im.nodeInformer == nil {
		im.nodeInformer = im.informerFactory.Core().V1().Nodes().Informer()
	}

	_, err := im.nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on node listener. Error: %v", err)
	}
	return nil
}

// AddCSINodeListener hooks up add, update, delete callbacks.
func (im *InformerManager) AddCSINodeListener(ctx context.Context, add func(obj interface{}),
	update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	if im.nodeInformer == nil {
		im.nodeInformer = im.informerFactory.Storage().V1().CSINodes().Informer()
	}

	_, err := im.nodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on CSINode listener. Error: %v", err)
	}
	return nil
}

// AddPVCListener hooks up add, update, delete callbacks.
func (im *InformerManager) AddPVCListener(ctx context.Context, add func(obj interface{}),
	update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	if im.pvcInformer == nil {
		im.pvcInformer = im.informerFactory.Core().V1().PersistentVolumeClaims().Informer()
		if err := im.pvcInformer.SetTransform(TransformStripManagedFields); err != nil {
			log.Warnf("failed to set managedFields-stripping transform on PVC informer: %v", err)
		}
	}
	im.pvcSynced = im.pvcInformer.HasSynced

	_, err := im.pvcInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on PVC listener. Error: %v", err)
	}
	return nil
}

// AddPVCIndexers registers the PVC informer with the factory, if it is not registered yet, and adds
// indexers to it. It must be called before Listen, because indexers cannot be added to an informer
// that has started.
func (im *InformerManager) AddPVCIndexers(indexers cache.Indexers) error {
	informer := im.informerFactory.Core().V1().PersistentVolumeClaims().Informer()
	if im.pvcInformer == nil {
		im.pvcInformer = informer
		if err := im.pvcInformer.SetTransform(TransformStripManagedFields); err != nil {
			logger.GetLoggerWithNoContext().Warnf(
				"failed to set managedFields-stripping transform on PVC informer: %v", err)
		}
	}
	im.pvcSynced = im.pvcInformer.HasSynced
	return informer.AddIndexers(indexers)
}

// GetPVCInformer returns the PVC informer, or nil if no PVC listener or indexer was registered
// before Listen.
func (im *InformerManager) GetPVCInformer() cache.SharedIndexInformer {
	if im.pvcInformer == nil {
		return nil
	}
	return im.informerFactory.Core().V1().PersistentVolumeClaims().Informer()
}

// AddPVListener hooks up add, update, delete callbacks.
func (im *InformerManager) AddPVListener(ctx context.Context, add func(obj interface{}),
	update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	if im.pvInformer == nil {
		im.pvInformer = im.informerFactory.Core().V1().PersistentVolumes().Informer()
		if err := im.pvInformer.SetTransform(TransformStripManagedFields); err != nil {
			log.Warnf("failed to set managedFields-stripping transform on PV informer: %v", err)
		}
	}
	im.pvSynced = im.pvInformer.HasSynced

	_, err := im.pvInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on PV listener. Error: %v", err)
	}
	return nil
}

// InitNamespaceInformer registers the cluster Namespace shared informer with the factory (no event handlers).
// Idempotent. Call before Listen when only the Namespace lister/cache is needed (e.g. WCP FVS).
func (im *InformerManager) InitNamespaceInformer() {
	if im.namespaceInformer != nil {
		return
	}
	im.namespaceInformer = im.informerFactory.Core().V1().Namespaces().Informer()
	im.namespaceSynced = im.namespaceInformer.HasSynced
}

// AddNamespaceListener hooks up add, update, delete callbacks.
func (im *InformerManager) AddNamespaceListener(ctx context.Context, add func(obj interface{}),
	update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	im.InitNamespaceInformer()

	_, err := im.namespaceInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on namespace listener. Error: %v", err)
	}
	return nil
}

// AddConfigMapListener hooks up add, update, delete callbacks.
func (im *InformerManager) AddConfigMapListener(ctx context.Context, client clientset.Interface, namespace string,
	add func(obj interface{}), update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	if im.configMapInformer == nil {
		im.configMapInformer = v1.NewFilteredConfigMapInformer(client, namespace,
			resyncPeriodConfigMapInformer, cache.Indexers{}, nil)
	}
	im.configMapSynced = im.configMapInformer.HasSynced

	_, err := im.configMapInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on configmap listener. Error: %v", err)
	}
	stopCh := make(chan struct{})
	// Since NewFilteredConfigMapInformer is not part of the informer factory,
	// we need to invoke the Run() explicitly to start the shared informer.
	go im.configMapInformer.Run(stopCh)
	return nil
}

// InitPodInformer registers the Pod shared informer with the factory (no event handlers).
// Idempotent. Call before Listen when only the Pod lister/cache is needed (e.g. WCP host-local
// placement). A listener added later through AddPodListener shares the same informer.
// managedFields are stripped from the cached Pods, as for the PV and PVC informers.
func (im *InformerManager) InitPodInformer(ctx context.Context) {
	if im.podInformer != nil {
		return
	}
	log := logger.GetLogger(ctx)
	im.podInformer = im.informerFactory.Core().V1().Pods().Informer()
	if err := im.podInformer.SetTransform(TransformStripManagedFields); err != nil {
		log.Warnf("failed to set managedFields-stripping transform on Pod informer: %v", err)
	}
	im.podSynced = im.podInformer.HasSynced
}

// AddPodListener hooks up add, update, delete callbacks.
func (im *InformerManager) AddPodListener(ctx context.Context, add func(obj interface{}),
	update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	if im.podInformer == nil {
		im.podInformer = im.informerFactory.Core().V1().Pods().Informer()
	}
	im.podSynced = im.podInformer.HasSynced

	_, err := im.podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on Pod listener. Error: %v", err)
	}
	return nil
}

// InitVolumeAttachmentInformer registers the cluster VolumeAttachment shared informer with the
// factory (no event handlers). Idempotent. Call before Listen when only the VolumeAttachment
// lister/cache is needed (e.g. DP operator).
func (im *InformerManager) InitVolumeAttachmentInformer() {
	if im.volumeAttachmentInformer != nil {
		return
	}
	im.volumeAttachmentInformer = im.informerFactory.Storage().V1().VolumeAttachments().Informer()
	if err := im.volumeAttachmentInformer.SetTransform(TransformStripManagedFields); err != nil {
		logger.GetLoggerWithNoContext().Warnf(
			"failed to set managedFields-stripping transform on VolumeAttachment informer: %v", err)
	}
	im.volumeAttachmentSynced = im.volumeAttachmentInformer.HasSynced
}

// GetVolumeAttachmentInformer returns the registered VolumeAttachment informer, or nil if
// InitVolumeAttachmentInformer was not called before Listen.
func (im *InformerManager) GetVolumeAttachmentInformer() cache.SharedIndexInformer {
	return im.volumeAttachmentInformer
}

// AddVolumeAttachmentListener hooks up add, update, delete callbacks.
func (im *InformerManager) AddVolumeAttachmentListener(ctx context.Context, add func(obj interface{}),
	update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	im.InitVolumeAttachmentInformer()

	_, err := im.volumeAttachmentInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on volume attachment listener. Error: %v",
			err)
	}
	return nil
}

// SetSnapshotInformerFactory initialises the snapshot informer factory on an existing
// InformerManager. No-op if the factory is already set or snapshotClient is nil.
// This allows callers to defer the snapshot factory setup until after the FSS state is known.
func (im *InformerManager) SetSnapshotInformerFactory(snapshotClient snapclientset.Interface) {
	if im.snapshotInformerFactory != nil || snapshotClient == nil {
		return
	}
	im.snapshotInformerFactory = externalversions.NewSharedInformerFactory(snapshotClient, noResyncPeriodFunc())
}

// AddSnapshotListener hooks up add, update, delete callbacks.
// Returns an error if the snapshot informer factory was not initialised (i.e. no snapshot client
// was provided when the InformerManager was created).
func (im *InformerManager) AddSnapshotListener(ctx context.Context,
	add func(obj any),
	update func(oldObj, newObj any),
	remove func(obj any)) error {
	log := logger.GetLogger(ctx)
	if im.snapshotInformerFactory == nil {
		return logger.LogNewErrorf(log, "snapshot informer factory is not initialised; "+
			"ensure a snapshot client was provided when creating the InformerManager")
	}
	if im.snapshotInformer == nil {
		im.snapshotInformer = im.snapshotInformerFactory.
			Snapshot().V1().VolumeSnapshots().Informer()
	}

	_, err := im.snapshotInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(
			log, "failed to add event handler on snapshot listener. Error: %v", err)
	}

	return nil
}

// GetPVLister returns PV Lister for the calling informer manager.
func (im *InformerManager) GetPVLister() corelisters.PersistentVolumeLister {
	return im.informerFactory.Core().V1().PersistentVolumes().Lister()
}

// GetPVCLister returns PVC Lister for the calling informer manager.
func (im *InformerManager) GetPVCLister() corelisters.PersistentVolumeClaimLister {
	return im.informerFactory.Core().V1().PersistentVolumeClaims().Lister()
}

// GetConfigMapLister returns ConfigMap Lister for the calling informer manager.
func (im *InformerManager) GetConfigMapLister() corelisters.ConfigMapLister {
	return im.informerFactory.Core().V1().ConfigMaps().Lister()
}

// GetPodLister returns Pod Lister for the calling informer manager.
func (im *InformerManager) GetPodLister() corelisters.PodLister {
	return im.informerFactory.Core().V1().Pods().Lister()
}

// GetVolumeAttachmentLister returns the VolumeAttachment lister backed by the shared informer
// factory. The caller must register the underlying informer first via
// InitVolumeAttachmentInformer (or AddVolumeAttachmentListener) before Listen() so the cache
// is started and waited on. On Workload and Vanilla-controller flavors the k8sorchestrator
// also registers a VolumeAttachment listener on the same singleton, so callers reuse that
// informer instead of starting a second one.
func (im *InformerManager) GetVolumeAttachmentLister() storagelistersv1.VolumeAttachmentLister {
	return im.informerFactory.Storage().V1().VolumeAttachments().Lister()
}

// Client returns the Kubernetes clientset associated with this informer manager.
func (im *InformerManager) Client() clientset.Interface {
	return im.client
}

// GetNamespaceLister returns the Namespace lister for the shared factory (register the informer via
// InitNamespaceInformer or AddNamespaceListener before relying on cache contents).
func (im *InformerManager) GetNamespaceLister() corelisters.NamespaceLister {
	return im.informerFactory.Core().V1().Namespaces().Lister()
}

// NamespaceInformerSynced returns the namespace informer's HasSynced func, or nil if not registered.
func (im *InformerManager) NamespaceInformerSynced() cache.InformerSynced {
	return im.namespaceSynced
}

// PVCInformerSynced returns the HasSynced func of the shared PVC informer. The informer is taken
// from the factory, which has its own lock, so this is safe to call while another goroutine
// registers PVC listeners. The func reports false until the factory is started by Listen.
func (im *InformerManager) PVCInformerSynced() cache.InformerSynced {
	return im.informerFactory.Core().V1().PersistentVolumeClaims().Informer().HasSynced
}

// PVInformerSynced returns the HasSynced func of the shared PV informer. The informer is taken from
// the factory, which has its own lock, so this is safe to call while another goroutine registers PV
// listeners. The func reports false until the factory is started by Listen.
func (im *InformerManager) PVInformerSynced() cache.InformerSynced {
	return im.informerFactory.Core().V1().PersistentVolumes().Informer().HasSynced
}

// Listen starts the Informers and waits for every registered informer's cache to sync.
// Only informers whose HasSynced func has been captured (via Add*Listener or Init*Informer)
// are waited on; unregistered ones are skipped, so callers don't have to register all
// informers to get a cache-sync wait for the ones they do register.
func (im *InformerManager) Listen() (stopCh <-chan struct{}) {
	go im.informerFactory.Start(im.stopCh)
	var synced []cache.InformerSynced
	for _, fn := range []cache.InformerSynced{
		im.pvSynced, im.pvcSynced, im.podSynced, im.configMapSynced,
		im.namespaceSynced, im.volumeAttachmentSynced,
	} {
		if fn != nil {
			synced = append(synced, fn)
		}
	}
	if len(synced) > 0 {
		if !cache.WaitForCacheSync(im.stopCh, synced...) {
			return
		}
	}

	if im.snapshotInformerFactory != nil {
		go im.snapshotInformerFactory.Start(im.stopCh)
		cacheSync := im.snapshotInformerFactory.WaitForCacheSync(im.stopCh)
		for _, isSynced := range cacheSync {
			if !isSynced {
				return
			}
		}
	}

	return im.stopCh
}

// NewConfigMapListener creates a new configmap listener in the given namespace.
// NOTE: This creates a NewSharedIndexInformer everytime and does not use the informer factory.
// Only use this function when you need a configmap listener in a different namespace than the
// one already present in the informer factory.
func NewConfigMapListener(ctx context.Context, client clientset.Interface, namespace string,
	add func(obj interface{}), update func(oldObj, newObj interface{}), remove func(obj interface{})) error {
	log := logger.GetLogger(ctx)
	configMapInformer := v1.NewFilteredConfigMapInformer(client, namespace, resyncPeriodConfigMapInformer,
		cache.Indexers{}, nil)

	_, err := configMapInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    add,
		UpdateFunc: update,
		DeleteFunc: remove,
	})
	if err != nil {
		return logger.LogNewErrorf(log, "failed to add event handler on configmap listener. Error: %v", err)
	}
	stopCh := make(chan struct{})
	go configMapInformer.Run(stopCh)
	return nil
}
