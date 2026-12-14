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

package e2e

import (
	"context"
	"os"
	"slices"
	"strings"
	"time"

	snapv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	snapclient "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/util/wait"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/kubernetes/test/e2e/framework"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/k8sorchestrator"
	cnsoperatortypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/syncer/cnsoperator/types"
)

var _ = ginkgo.Describe("Linked clone full-clone fallback", func() {
	f := framework.NewDefaultFramework("linked-clone-fallback")

	ginkgo.It("follows the Supervisor capability when CNS cannot create a linked clone", func(ctx context.Context) {
		sc := os.Getenv("LINKED_CLONE_FALLBACK_STORAGE_CLASS")
		if sc == "" {
			ginkgo.Skip("requires a storage class whose policy permits full clones and rejects linked clones")
		}
		bootstrap()
		if !supervisorCluster && !guestCluster {
			ginkgo.Skip("requires a Supervisor or guest cluster")
		}
		admin, client := initializeClusterClientsByUserRoles(f.ClientSet)
		namespace := getNamespaceToRunTests(f)
		snapshots, class := fallbackSnapshotClient(ctx, f)
		claims := client.CoreV1().PersistentVolumeClaims(namespace)
		source, err := claims.Create(ctx, fallbackClaimSpec(sc, resource.MustParse("2Gi"), ""), metav1.CreateOptions{})
		framework.ExpectNoError(err)
		ginkgo.DeferCleanup(claims.Delete, source.Name, metav1.DeleteOptions{})
		sourcePVs, err := WaitForPVClaimBoundPhase(ctx, client,
			[]*v1.PersistentVolumeClaim{source}, framework.ClaimProvisionTimeout)
		framework.ExpectNoError(err)

		snapshot := createFallbackTestSnapshot(ctx, snapshots, namespace, class, source.Name)
		clone, err := claims.Create(ctx, fallbackClaimSpec(sc, resource.MustParse("2Gi"), snapshot.Name),
			metav1.CreateOptions{})
		framework.ExpectNoError(err)

		if GetBoolEnvVarOrDefault("LINKED_CLONE_FALLBACK_CAPABILITY_DISABLED", false) {
			verifyLinkedCloneRejection(ctx, client, clone, source, sourcePVs[0])
			return
		}

		ginkgo.DeferCleanup(claims.Delete, clone.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &clone.UID},
		})
		_, err = WaitForPVClaimBoundPhase(ctx, client,
			[]*v1.PersistentVolumeClaim{clone}, framework.ClaimProvisionTimeout)
		framework.ExpectNoError(err)
		pv := verifyFallbackVolume(ctx, admin, client, namespace, clone.Name, false)
		if guestCluster {
			supervisorPVC := getPVCFromSupervisorCluster(pv.Spec.CSI.VolumeHandle)
			gomega.Expect(supervisorPVC.Annotations).To(gomega.HaveKeyWithValue(common.AnnKeyLinkedCloneFallback, "true"))
		}
		verifyFallbackVolumeOperations(ctx, admin, client, snapshots, class, namespace, clone.Name, pv, snapshot, true)
	})

	ginkgo.It("reconciles a fallback volume provisioned before the guest upgrade", func(ctx context.Context) {
		claim := os.Getenv("LINKED_CLONE_FALLBACK_UPGRADE_PVC")
		if claim == "" {
			ginkgo.Skip("requires a dedicated historical fallback PVC and its source snapshot")
		}
		bootstrap()
		if !guestCluster {
			ginkgo.Skip("requires an upgraded guest cluster")
		}
		namespace := GetAndExpectStringEnvVar("LINKED_CLONE_FALLBACK_UPGRADE_NAMESPACE")
		snapshotName := GetAndExpectStringEnvVar("LINKED_CLONE_FALLBACK_UPGRADE_SNAPSHOT")
		admin, client := initializeClusterClientsByUserRoles(f.ClientSet)
		snapshots, class := fallbackSnapshotClient(ctx, f)
		pv := verifyFallbackVolume(ctx, admin, client, namespace, claim, true)
		supervisorPVC := getPVCFromSupervisorCluster(pv.Spec.CSI.VolumeHandle)
		gomega.Expect(supervisorPVC.Annotations).To(gomega.HaveKeyWithValue(common.AnnKeyLinkedCloneFallback, "true"))
		snapshot, err := snapshots.SnapshotV1().VolumeSnapshots(namespace).Get(ctx, snapshotName, metav1.GetOptions{})
		framework.ExpectNoError(err)
		gomega.Expect(pv.Spec.CSI.VolumeAttributes[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID]).
			To(gomega.Equal(string(snapshot.UID)), "historical PV must reference the requested source snapshot")
		verifyFallbackVolumeOperations(ctx, admin, client, snapshots, class, namespace, claim, pv, snapshot, false)
	})
})

func verifyLinkedCloneRejection(ctx context.Context, client clientset.Interface,
	clone, source *v1.PersistentVolumeClaim, sourcePV *v1.PersistentVolume) {
	supervisorClient, supervisorNamespace, supervisorName := client, clone.Namespace, clone.Name
	var observed *v1.PersistentVolumeClaim
	ginkgo.DeferCleanup(func(ctx context.Context) {
		// Stop guest provisioning before cleaning up a pending Supervisor claim.
		err := client.CoreV1().PersistentVolumeClaims(clone.Namespace).Delete(ctx, clone.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &clone.UID},
		})
		if !apierrors.IsNotFound(err) {
			framework.ExpectNoError(err)
			framework.ExpectNoError(common.WaitForPVCDeleted(ctx, client, clone.Name, clone.Namespace, pollTimeout))
		}
		if guestCluster && observed != nil {
			framework.ExpectNoError(cleanupRejectedSupervisorClaim(ctx, supervisorClient, observed))
		}
	})
	if guestCluster {
		supervisorClient, supervisorNamespace = getSvcClientAndNamespace()
		prefix, ok := strings.CutSuffix(sourcePV.Spec.CSI.VolumeHandle, string(source.UID))
		gomega.Expect(ok && strings.HasSuffix(prefix, "-")).To(gomega.BeTrue(), "expected a pvCSI volume handle")
		supervisorName = prefix + string(clone.UID)
	}
	claims := supervisorClient.CoreV1().PersistentVolumeClaims(supervisorNamespace)
	err := wait.PollUntilContextTimeout(ctx, poll, framework.ClaimProvisionTimeout, true,
		func(ctx context.Context) (bool, error) {
			pvc, err := claims.Get(ctx, supervisorName, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			if observed == nil {
				observed = pvc
			}
			gomega.Expect(pvc.UID).To(gomega.Equal(observed.UID))
			gomega.Expect(pvc.Status.Phase).NotTo(gomega.Equal(v1.ClaimBound))
			gomega.Expect(pvc.Annotations).NotTo(gomega.HaveKey(common.AnnKeyLinkedCloneFallback))
			events, err := supervisorClient.CoreV1().Events(supervisorNamespace).List(ctx, metav1.ListOptions{
				FieldSelector: fields.OneTermEqualSelector("involvedObject.uid", string(pvc.UID)).String(),
			})
			if err != nil {
				return false, err
			}
			for _, event := range events.Items {
				if event.Reason == "ProvisioningFailed" &&
					strings.Contains(event.Message, "vim.fault.CnsLinkedCloneNotSupportedFault") {
					return true, nil
				}
			}
			return false, nil
		})
	framework.ExpectNoError(err, "waiting for the typed CNS linked clone rejection on the Supervisor PVC")
	current, err := client.CoreV1().PersistentVolumeClaims(clone.Namespace).Get(ctx, clone.Name, metav1.GetOptions{})
	framework.ExpectNoError(err)
	gomega.Expect(current.Status.Phase).To(gomega.Equal(v1.ClaimPending))
	gomega.Expect(current.Annotations).NotTo(gomega.HaveKey(common.AnnKeyLinkedCloneFallback))
}

// No guest PV exists for the rejected request, so DeleteVolume may never
// run. Only clean up the original unbound claim, even if its name is reused.
func cleanupRejectedSupervisorClaim(ctx context.Context, client clientset.Interface,
	observed *v1.PersistentVolumeClaim) error {
	claims := client.CoreV1().PersistentVolumeClaims(observed.Namespace)
	return wait.PollUntilContextTimeout(ctx, poll, pollTimeout, true, func(ctx context.Context) (bool, error) {
		pvc, err := claims.Get(ctx, observed.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if pvc.UID != observed.UID {
			return true, nil
		}
		if pvc.Status.Phase != v1.ClaimPending || pvc.Spec.VolumeName != "" {
			// Leave a bound volume to the normal guest reclaim path.
			return false, nil
		}
		if pvc.DeletionTimestamp == nil {
			err = claims.Delete(ctx, pvc.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{
				UID: &observed.UID, ResourceVersion: &pvc.ResourceVersion,
			}})
		} else if i := slices.Index(pvc.Finalizers, cnsoperatortypes.CNSVolumeFinalizer); i >= 0 {
			// Mirror pvCSI DeleteVolume for this test claim only.
			pvc.Finalizers = slices.Delete(pvc.Finalizers, i, i+1)
			_, err = claims.Update(ctx, pvc, metav1.UpdateOptions{})
		}
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if apierrors.IsConflict(err) {
			return false, nil
		}
		return false, err
	})
}

func fallbackClaimSpec(sc string, size resource.Quantity, snapshot string) *v1.PersistentVolumeClaim {
	claim := &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "linked-clone-fallback-"},
		Spec: v1.PersistentVolumeClaimSpec{
			StorageClassName: &sc,
			AccessModes:      []v1.PersistentVolumeAccessMode{v1.ReadWriteOnce},
			Resources: v1.VolumeResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceStorage: size},
			},
		},
	}
	if snapshot != "" {
		claim.Annotations = map[string]string{common.AnnKeyLinkedClone: "true"}
		claim.Spec.DataSource = &v1.TypedLocalObjectReference{
			APIGroup: ptr.To(snapv1.GroupName), Kind: "VolumeSnapshot", Name: snapshot,
		}
	}
	return claim
}

func fallbackSnapshotClient(ctx context.Context, f *framework.Framework) (*snapclient.Clientset, string) {
	snapshots, err := snapclient.NewForConfig(f.ClientConfig())
	framework.ExpectNoError(err)
	class, err := createVolumeSnapshotClass(ctx, snapshots, string(snapv1.VolumeSnapshotContentDelete))
	framework.ExpectNoError(err)
	return snapshots, class.Name
}

func createFallbackTestSnapshot(ctx context.Context, client *snapclient.Clientset,
	namespace, class, pvc string) *snapv1.VolumeSnapshot {
	snapshots := client.SnapshotV1().VolumeSnapshots(namespace)
	snapshot, err := snapshots.Create(ctx, getVolumeSnapshotSpec(namespace, class, pvc), metav1.CreateOptions{})
	framework.ExpectNoError(err)
	ginkgo.DeferCleanup(func(ctx context.Context) {
		err := snapshots.Delete(ctx, snapshot.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &snapshot.UID},
		})
		if !apierrors.IsNotFound(err) {
			framework.ExpectNoError(err)
			framework.ExpectNoError(waitForVolumeSnapshotToBeDeleted(ctx, client, namespace, snapshot.Name))
		}
	})
	_, err = waitForVolumeSnapshotReadyToUse(*client, ctx, namespace, snapshot.Name)
	framework.ExpectNoError(err)
	return snapshot
}

func verifyFallbackVolume(ctx context.Context, admin, client clientset.Interface,
	namespace, claim string, historical bool) *v1.PersistentVolume {
	var pv *v1.PersistentVolume
	err := wait.PollUntilContextTimeout(ctx, poll, 35*time.Minute, true, func(ctx context.Context) (bool, error) {
		pvc, err := client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, claim, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		if pvc.Annotations[common.AnnKeyLinkedCloneFallback] != "true" {
			return false, nil
		}
		pv, err = admin.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		_, staleLabel := pv.Labels[common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID]
		if historical && pv.Annotations[common.AnnKeyLinkedCloneFallback] != "true" {
			return false, nil
		}
		return !staleLabel, nil
	})
	framework.ExpectNoError(err)
	if !historical {
		gomega.Expect(pv.Spec.CSI.VolumeAttributes).NotTo(
			gomega.HaveKey(common.VolumeContextAttributeLinkedCloneVolumeSnapshotSourceUID))
	}
	return pv
}

func verifyFallbackVolumeOperations(ctx context.Context, admin, client clientset.Interface,
	snapshots *snapclient.Clientset, class, namespace, claim string, pv *v1.PersistentVolume,
	sourceSnapshot *snapv1.VolumeSnapshot, provisionChild bool) {
	claims := client.CoreV1().PersistentVolumeClaims(namespace)
	pvc, err := claims.Get(ctx, claim, metav1.GetOptions{})
	framework.ExpectNoError(err)
	gomega.Expect(pvc.Spec.VolumeName).To(gomega.Equal(pv.Name))
	gomega.Expect(pv.Spec.ClaimRef).NotTo(gomega.BeNil())
	gomega.Expect(pvc.UID).To(gomega.Equal(pv.Spec.ClaimRef.UID))
	source, err := k8sorchestrator.GetPVCDataSource(ctx, pvc)
	framework.ExpectNoError(err)
	gomega.Expect(source).NotTo(gomega.BeNil())
	gomega.Expect(source.Kind).To(gomega.Equal("VolumeSnapshot"))
	gomega.Expect(source.APIVersion).To(gomega.Equal(snapv1.GroupName))
	gomega.Expect(source.Namespace).To(gomega.Equal(sourceSnapshot.Namespace))
	gomega.Expect(source.Name).To(gomega.Equal(sourceSnapshot.Name))
	err = snapshots.SnapshotV1().VolumeSnapshots(namespace).Delete(ctx, sourceSnapshot.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: &sourceSnapshot.UID},
	})
	framework.ExpectNoError(err)
	framework.ExpectNoError(waitForVolumeSnapshotToBeDeleted(ctx, snapshots, namespace, sourceSnapshot.Name))
	size := pvc.Spec.Resources.Requests[v1.ResourceStorage]
	size.Add(resource.MustParse("1Gi"))
	pvc, err = expandPVCSize(pvc, size, client)
	framework.ExpectNoError(err)
	framework.ExpectNoError(waitForPvResizeForGivenPvc(pvc, admin, totalResizeWaitPeriod))
	newSnapshot := createFallbackTestSnapshot(ctx, snapshots, namespace, class, claim)
	options := metav1.CreateOptions{}
	if !provisionChild {
		options.DryRun = []string{metav1.DryRunAll}
	}
	child, err := claims.Create(ctx, fallbackClaimSpec(*pvc.Spec.StorageClassName, size, newSnapshot.Name), options)
	framework.ExpectNoError(err, "linked clone request from a snapshot of the fallback volume")
	if provisionChild {
		ginkgo.DeferCleanup(claims.Delete, child.Name, metav1.DeleteOptions{})
		_, err = WaitForPVClaimBoundPhase(ctx, client,
			[]*v1.PersistentVolumeClaim{child}, framework.ClaimProvisionTimeout)
		framework.ExpectNoError(err)
		verifyFallbackVolume(ctx, admin, client, namespace, child.Name, false)
	}
}
