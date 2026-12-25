/*
Copyright 2020 The Kubernetes Authors.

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

package storagepool

import (
	"context"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/vmware/govmomi/vim25/soap"
	vimtypes "github.com/vmware/govmomi/vim25/types"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	cnsvsphere "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/vsphere"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

// StorageClassWatch keeps state to watch storage classes and keep
// an in-memory cache of datastore / storage pool accessibility.
type StorageClassWatch struct {
	scWatch   watch.Interface
	clientset kubernetes.Interface
	vc        *cnsvsphere.VirtualCenter
	// policyToScMap maps storage policy ID -> StorageClass name -> StorageClass. The cache is only
	// refreshed when a StorageClass is added, deleted or its storage policy changes, so the stored
	// objects can be stale in every other field (annotations, labels, ...). Only use it to look up
	// names and policy IDs. Read anything else from the API server.
	policyToScMap  map[string]map[string]*storagev1.StorageClass
	isHostLocalMap map[string]bool
	spController   *SpController

	dsPolicyCompatMapCache map[string][]string
	policyIDs              []string
	clusterIDs             []string

	// The fields below are only used by the watchStorageClass goroutine.

	// refreshCache is refreshStorageClassCache, replaceable in unit tests.
	refreshCache func(ctx context.Context) error
	// refreshRetry fires when a failed cache refresh must be retried. It is nil when the last
	// refresh succeeded.
	refreshRetry   <-chan time.Time
	refreshBackoff wait.Backoff
	// retryRequested receives from reconciles that failed outside of a cache refresh.
	retryRequested chan struct{}
	// hintDue holds the StorageClasses whose StoragePoolTypeHint annotation must be restored, and
	// when. hintRestored is the time of the last restore attempt. hintTimer fires at the earliest
	// due time and is nil when nothing is due.
	hintDue      map[string]time.Time
	hintRestored map[string]time.Time
	hintTimer    <-chan time.Time
}

// hintRestoreInterval is the minimum time between two restores of the StoragePoolTypeHint
// annotation of one StorageClass. If another writer keeps removing the annotation, restoring it
// every time would turn into an endless loop of writes (UBMCNS-2939).
const hintRestoreInterval = time.Minute

// newRefreshBackoff returns the delays between retries of a failed cache refresh: 5s, doubling up
// to 5 minutes. After Steps runs out, Step() keeps returning the last delay.
func newRefreshBackoff() wait.Backoff {
	return wait.Backoff{Duration: 5 * time.Second, Factor: 2, Steps: 10, Cap: 5 * time.Minute}
}

// Watch storage classes that pertain to our CSI driver.
//
// The goal is two fold:
// a) Keep a in-memory cache of all storage classes so when we remediate
//
//	other things, like StoragePool, we have cheap access to the
//	classes.
//
// b) Put annotations on the StorageClass that contain information
//
//	about the underlying Storage Policy in VC.
//
// This function starts a go-routine which processes watch fires.
func startStorageClassWatch(ctx context.Context,
	spController *SpController, cfg *rest.Config) (*StorageClassWatch, error) {
	log := logger.GetLogger(ctx)
	w := &StorageClassWatch{
		refreshBackoff: newRefreshBackoff(),
		retryRequested: make(chan struct{}, 1),
		hintDue:        make(map[string]time.Time),
		hintRestored:   make(map[string]time.Time),
	}
	w.refreshCache = w.refreshStorageClassCache
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Errorf("Failed to create K8s client using config. Err: %+v", err)
		return nil, err
	}
	w.clientset = clientset
	w.vc = spController.vc
	w.clusterIDs = spController.clusterIDs
	w.spController = spController
	w.isHostLocalMap = make(map[string]bool)

	err = renewStorageClassWatch(ctx, w)
	if err != nil {
		return nil, err
	}

	go w.watchStorageClass(ctx)
	return w, nil
}

// As our watch can and will expire, we need a helper to renew it.
// Note that after we re-new it, we will get a bunch of ADDED events, triggering
// a full remediation.
func renewStorageClassWatch(ctx context.Context, w *StorageClassWatch) error {
	var err error
	scClient := w.clientset.StorageV1().StorageClasses()
	// This means every 24h our watch may expire and require to be re-created.
	// When that happens, we need to do a full remediation, hence we change
	// from 30m (default) to 24h.
	timeout := int64(60 * 60 * 24) // 24h
	w.scWatch, err = scClient.Watch(
		ctx,
		metav1.ListOptions{
			TimeoutSeconds: &timeout,
		})
	return err
}

// Handler for storage class watch firing. Mostly handles shutdown and
// watch renewal. A StorageClass that is new, deleted or has a new storage policy
// triggers a full remediation via refreshStorageClassCache(), which is retried
// with backoff if it fails. A known StorageClass whose StoragePoolTypeHint
// annotation is missing or incomplete only gets that annotation restored.
// The watch gets triggered immediately if there is any storage class present,
// and hence the cache gets updated on startup and is ready to serve
// getDatastoreToPolicyCompatibility() from the cache.
func (w *StorageClassWatch) watchStorageClass(ctx context.Context) {
	log := logger.GetLogger(ctx)

	done := false
	for !done {
		select {
		case <-ctx.Done():
			log.Infof("watchStorageClass shutdown. ctxErr: %+v", ctx.Err())
			done = true
		case e, ok := <-w.scWatch.ResultChan():
			if !ok {
				log.Info("watchStorageClass watch not ok")

				err := renewStorageClassWatch(ctx, w)
				if err != nil {
					// XXX: Not sure how to handle this, as we need this watch.
					// So crash and let restart perform any remediation required.
					log.Error(err, "Fatal event, couldn't renew storage class watch")
					os.Exit(3)
					return
				}
				continue
			}
			// Run this task on a separate log context that has a separate TraceId
			// for every invocation.
			taskCtx := logger.NewContextWithLogger(ctx)
			sc, ok := e.Object.(*storagev1.StorageClass)
			if !ok {
				continue
			}
			if e.Type == watch.Deleted {
				delete(w.hintDue, sc.Name)
				delete(w.hintRestored, sc.Name)
			}
			if w.needsRefreshStorageClassCache(taskCtx, sc, e.Type) {
				w.refreshOrScheduleRetry(taskCtx)
			} else if e.Type != watch.Deleted {
				w.checkSPTypeHint(taskCtx, sc)
			}
		case <-w.retryRequested:
			// One pending retry covers all failures, including those of the refresh itself.
			if w.refreshRetry == nil {
				w.refreshRetry = time.After(w.refreshBackoff.Step())
			}
		case <-w.refreshRetry:
			w.refreshOrScheduleRetry(logger.NewContextWithLogger(ctx))
		case <-w.hintTimer:
			w.restoreDueHints(logger.NewContextWithLogger(ctx))
		}
	}
	log.Info("watchStorageClass ends")
}

// refreshOrScheduleRetry refreshes the cache and, if that fails, schedules another attempt. Without
// the retry, a StorageClass that is already in policyToScMap would not trigger a refresh again, and
// isHostLocalMap and the StoragePools would stay outdated.
func (w *StorageClassWatch) refreshOrScheduleRetry(ctx context.Context) {
	log := logger.GetLogger(ctx)
	if err := w.refreshCache(ctx); err != nil {
		delay := w.refreshBackoff.Step()
		log.Errorf("refreshStorageClassCache failed, retrying in %v. err: %v", delay, err)
		w.refreshRetry = time.After(delay)
		return
	}
	w.refreshRetry = nil
	w.refreshBackoff = newRefreshBackoff()
}

// requestRetry asks the watch goroutine to redo the refresh and the full reconcile later. It does not
// block and can be called from any goroutine.
func (w *StorageClassWatch) requestRetry() {
	select {
	case w.retryRequested <- struct{}{}:
	default:
	}
}

// checkSPTypeHint restores the StoragePoolTypeHint annotation if the given StorageClass is in the
// cache but its annotation does not list the types of all compatible StoragePools, because another
// writer removed it or the StorageClass was recreated.
// PlacePersistenceVolumeClaim needs the annotation to place vSAN Direct and vSAN SNA volumes. The
// restore is delayed if the previous one was less than hintRestoreInterval ago.
func (w *StorageClassWatch) checkSPTypeHint(ctx context.Context, sc *storagev1.StorageClass) {
	if _, cached := w.policyToScMap[getStoragePolicyIDFromSC(sc)][sc.Name]; !cached {
		return
	}
	// The annotation being present is not enough: applyIntendedState only writes the type of its own
	// StoragePool, so after a removal the annotation can come back with some of the types missing.
	current := strings.Split(sc.Annotations[spTypeAnnotationKey], ",")
	if !slices.ContainsFunc(w.spController.spTypesForStorageClass(sc.Name), func(dsType string) bool {
		return !slices.Contains(current, dsType)
	}) {
		delete(w.hintDue, sc.Name)
		return
	}
	if _, scheduled := w.hintDue[sc.Name]; scheduled {
		return
	}
	due := time.Now()
	if last, ok := w.hintRestored[sc.Name]; ok && last.Add(hintRestoreInterval).After(due) {
		due = last.Add(hintRestoreInterval)
	}
	w.hintDue[sc.Name] = due
	w.restoreDueHints(ctx)
}

// restoreDueHints restores the StoragePoolTypeHint annotation of every StorageClass that is due and
// sets hintTimer for the remaining ones. A failed restore is tried again after hintRestoreInterval.
func (w *StorageClassWatch) restoreDueHints(ctx context.Context) {
	log := logger.GetLogger(ctx)
	now := time.Now()
	var next time.Time
	for scName, due := range w.hintDue {
		if !due.After(now) {
			delete(w.hintDue, scName)
			dsTypes := w.spController.spTypesForStorageClass(scName)
			if len(dsTypes) == 0 {
				// Not compatible with any known StoragePool. If that changes, the reconcile that
				// finds the compatible StoragePool writes the annotation.
				continue
			}
			w.hintRestored[scName] = now
			log.Infof("Restoring annotation %s of StorageClass %s", spTypeAnnotationKey, scName)
			err := addSPTypesToSC(ctx, w.clientset, scName, dsTypes)
			if err == nil || apierrors.IsNotFound(err) {
				continue
			}
			log.Errorf("Failed to restore annotation %s of StorageClass %s. err: %v", spTypeAnnotationKey, scName, err)
			due = now.Add(hintRestoreInterval)
			w.hintDue[scName] = due
		}
		if next.IsZero() || due.Before(next) {
			next = due
		}
	}
	w.hintTimer = nil
	if !next.IsZero() {
		w.hintTimer = time.After(time.Until(next))
	}
}

// isHostLocalProfile checks whether this profile has a subprofile which has
// the vSAN Host Local policy rule.
func isHostLocalProfile(profile cnsvsphere.SpbmPolicyContent) bool {
	for _, sub := range profile.Profiles {
		for _, role := range sub.Rules {
			if role.Ns == "VSAN" && role.CapID == "locality" && role.Value == "HostLocal" {
				return true
			}
		}
	}
	return false
}

// isHostLocal uses the cached info to know if a profileID refers to a policy
// with vSAN Host Local policy rule.
func (w *StorageClassWatch) isHostLocal(scName string) bool {
	return w.isHostLocalMap[scName]
}

// Returns true if the given StorageClass is not present in the cache yet, false
// otherwise.
func (w *StorageClassWatch) needsRefreshStorageClassCache(ctx context.Context, sc *storagev1.StorageClass,
	eventType watch.EventType) bool {
	log := logger.GetLogger(ctx)

	thisStoragePolicyID := getStoragePolicyIDFromSC(sc)
	if thisStoragePolicyID == "" {
		// Our cache only has StorageClasses created by vSphere.
		return false
	}
	// Lookup StorageClass from our cache.
	_, found := w.policyToScMap[thisStoragePolicyID][sc.Name]
	switch eventType {
	case watch.Added, watch.Modified:
		// Need to refresh our cache if this StorageClass is missing. The cache is keyed by policy ID,
		// so a StorageClass whose storage policy changed is not found under its new policy ID and
		// is covered by this check too. Comparing the whole object would also fire on metadata-only
		// changes such as annotations, including the StoragePoolTypeHint annotation this controller
		// writes itself, which turns every write into another full reconcile (UBMCNS-2939). A missing
		// or incomplete StoragePoolTypeHint annotation is handled by checkSPTypeHint.
		if !found {
			log.Infof("StorageClassWatch cache refresh due to %s", sc.Name)
			return true
		}
	case watch.Deleted:
		// Need to refresh our cache since this StorageClass is going away.
		if found {
			log.Infof("StorageClassWatch cache refresh due to delete of %s", sc.Name)
			return true
		}
	}
	return false
}

// Refresh the storage class cache and do a full remediation.
// The cache contains a convenient lookup table mapping from policyId to
// storage class content. We also ensure to put our annotation on the storage
// classes.
func (w *StorageClassWatch) refreshStorageClassCache(ctx context.Context) error {
	log := logger.GetLogger(ctx)

	scList, err := w.clientset.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("Failed to query Storage Classes. Err: %+v", err)
		return err
	}

	policyIDs := make([]string, 0)
	policyToSCMap := make(map[string]map[string]*storagev1.StorageClass)
	for idx, sc := range scList.Items {
		policyID := getStoragePolicyIDFromSC(&sc)
		if policyID == "" {
			continue
		}

		if _, ok := policyToSCMap[policyID]; !ok {
			policyToSCMap[policyID] = make(map[string]*storagev1.StorageClass)
			policyIDs = append(policyIDs, policyID)
		}
		policyToSCMap[policyID][scList.Items[idx].Name] = &scList.Items[idx]
	}
	w.policyToScMap = policyToSCMap
	w.policyIDs = policyIDs

	profiles, err := w.fetchPolicies(ctx)
	if err != nil {
		log.Errorf("fetchPolicies failed. err: %v", err)
		return err
	}

	isHostLocalMap := make(map[string]bool)
	for _, profile := range profiles {
		for _, sc := range w.policyToScMap[profile.ID] {
			isHostLocalMap[sc.Name] = isHostLocalProfile(profile)
			log.Infof("sc %s is hostLocal: %t", sc.Name, w.isHostLocalMap[sc.Name])
		}
	}
	w.isHostLocalMap = isHostLocalMap

	err = ReconcileAllStoragePools(ctx, w, w.spController)
	if err != nil {
		log.Errorf("ReconcileAllStoragePools failed. err: %v", err)
		return err
	}

	return nil
}

// fetchPolicies for known valid policyIDs from SPBM. The PbmRetrieveContent()
// is a batch API that returns the profile contents for given profileIds. If
// any of the input profile IDs are invalid, then it returns an empty list of
// profiles and an error that lists all the invalid profile IDs. In such a case,
// this function removes invalid profileIds from the input and makes a second
// call to PbmRetrieveContent() with just the valid ones.
func (w *StorageClassWatch) fetchPolicies(ctx context.Context) ([]cnsvsphere.SpbmPolicyContent, error) {
	log := logger.GetLogger(ctx)
	var profiles []cnsvsphere.SpbmPolicyContent
	var err error
	policyIds := w.policyIDs
	for i := 0; i < 2; i++ {
		profiles, err = w.vc.PbmRetrieveContent(ctx, policyIds)
		if err != nil {
			// Ignore non-existent stale profileIDs and continue with those that
			// were fetched.
			isInvalidProfileErr, invalidProfiles := isInvalidProfileErr(ctx, err)
			if !isInvalidProfileErr {
				log.Errorf("Failed to retrieve policy contents for invalid profiles: %v", invalidProfiles)
				return nil, err
			}
			if len(invalidProfiles) == 0 {
				log.Errorf("Did not get the invalid profile IDs in error from SPBM. err: %v", err)
				break
			}
			// Remove the invalid profiles from policyIds and fetch valid profiles
			// once again.
			log.Infof("Removing invalid profileIds %v from cache: %v", invalidProfiles, w.policyIDs)
			invalidProfileMap := make(map[string]bool, len(invalidProfiles))
			for _, p := range invalidProfiles {
				invalidProfileMap[p] = true
			}
			validProfileIds := make([]string, 0)
			for _, p := range w.policyIDs {
				if !invalidProfileMap[p] {
					validProfileIds = append(validProfileIds, p)
				}
			}
			policyIds = validProfileIds
		} else {
			log.Debugf("Successfully retrieved content of policies %v", policyIds)
			break
		}
	}
	return profiles, err
}

// isInvalidProfileErr returns whether the given error is an InvalidArgument
// for the profileId returned by SPBM. If yes, this function also returns the
// list of profileIds that are invalid.
func isInvalidProfileErr(ctx context.Context, err error) (bool, []string) {
	log := logger.GetLogger(ctx)
	if !soap.IsSoapFault(err) {
		return false, nil
	}
	soapFault := soap.ToSoapFault(err)
	vimFault, isInvalidArgumentErr := soapFault.VimFault().(vimtypes.InvalidArgument)
	if isInvalidArgumentErr && vimFault.InvalidProperty == "profileId" {
		// Parse the profile IDs from the error message.
		log.Errorf("Invalid profile error: %+v", soapFault.String)
		if strings.HasPrefix(soapFault.String, "Profile not found. Id:") {
			profiles := strings.TrimPrefix(soapFault.String, "Profile not found. Id:")
			split := strings.Split(profiles, ",")
			profilesSlice := make([]string, 0)
			for i := range split {
				s := strings.TrimSpace(split[i])
				if s != "" {
					profilesSlice = append(profilesSlice, s)
				}
			}
			log.Debugf("isInvalidProfileErr %v", profilesSlice)
			return true, profilesSlice
		}
		// If the error returned from SPBM does not have profileIDs, return nil.
		return true, nil
	}
	return false, nil
}

// Query SPBM to get the list of policies that the given list of datastores
// is compatible with. Returns a dict of format:
// datastoreMoId -> []string of policyIds
//
// If storage classes haven't recently changed, and if forceRefresh
// is false, will return cached data.
func (w *StorageClassWatch) getDatastoreToPolicyCompatibility(ctx context.Context,
	datastores []*cnsvsphere.DatastoreInfo, forceRefresh bool) (map[string][]string, error) {
	log := logger.GetLogger(ctx)
	if !forceRefresh {
		return w.dsPolicyCompatMapCache, nil
	}

	datastoreToPoliciesMap := make(map[string][]string)
	datastoreMorList := make([]vimtypes.ManagedObjectReference, 0)
	for _, ds := range datastores {
		datastoreMorList = append(datastoreMorList, ds.Datastore.Reference())
		datastoreToPoliciesMap[ds.Datastore.Reference().Value] = make([]string, 0)
	}

	for _, policyID := range w.policyIDs {
		compat, err := w.vc.PbmCheckCompatibility(ctx, datastoreMorList, policyID)
		if err != nil {
			if isInvalidProfileErr, _ := isInvalidProfileErr(ctx, err); isInvalidProfileErr {
				// Stale policyIDs can be skipped safely.
				log.Infof("Skipping non-existent policy %s that failed in check PBM compatibility %v with error %v",
					policyID, datastoreMorList, err)
				continue
			}

			return datastoreToPoliciesMap, err
		}

		for _, ds := range compat.CompatibleDatastores() {
			datastoreToPoliciesMap[ds.HubId] = append(datastoreToPoliciesMap[ds.HubId], policyID)
		}
	}

	w.dsPolicyCompatMapCache = datastoreToPoliciesMap
	return datastoreToPoliciesMap, nil
}
