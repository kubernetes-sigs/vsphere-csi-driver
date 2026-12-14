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
	fpv "k8s.io/kubernetes/test/e2e/framework/pv"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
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
		_, err = fpv.WaitForPVClaimBoundPhase(ctx, client,
			[]*v1.PersistentVolumeClaim{source}, framework.ClaimProvisionTimeout)
		framework.ExpectNoError(err)

		snapshot := createFallbackTestSnapshot(ctx, snapshots, namespace, class, source.Name)
		clone, err := claims.Create(ctx, fallbackClaimSpec(sc, resource.MustParse("2Gi"), snapshot), metav1.CreateOptions{})
		framework.ExpectNoError(err)
		ginkgo.DeferCleanup(claims.Delete, clone.Name, metav1.DeleteOptions{})

		if GetBoolEnvVarOrDefault("LINKED_CLONE_FALLBACK_CAPABILITY_DISABLED", false) {
			// The same storage class provisions the source above. Wait for external-provisioner
			// to report that the clone request itself failed, then check that it remains unbound.
			err = wait.PollUntilContextTimeout(ctx, poll, framework.ClaimProvisionTimeout, true,
				func(ctx context.Context) (bool, error) {
					events, err := client.CoreV1().Events(namespace).List(ctx, metav1.ListOptions{
						FieldSelector: fields.OneTermEqualSelector("involvedObject.uid", string(clone.UID)).String(),
					})
					if err != nil {
						return false, err
					}
					for _, event := range events.Items {
						if event.Reason == "ProvisioningFailed" {
							return true, nil
						}
					}
					return false, nil
				})
			framework.ExpectNoError(err)
			current, err := claims.Get(ctx, clone.Name, metav1.GetOptions{})
			framework.ExpectNoError(err)
			gomega.Expect(current.Status.Phase).To(gomega.Equal(v1.ClaimPending))
			gomega.Expect(current.Annotations).NotTo(gomega.HaveKey(common.AnnKeyLinkedCloneFallback))
			return
		}

		_, err = fpv.WaitForPVClaimBoundPhase(ctx, client,
			[]*v1.PersistentVolumeClaim{clone}, framework.ClaimProvisionTimeout)
		framework.ExpectNoError(err)
		pv := verifyFallbackVolume(ctx, admin, client, namespace, clone.Name, false)
		if guestCluster {
			supervisorPVC := getPVCFromSupervisorCluster(pv.Spec.CSI.VolumeHandle)
			gomega.Expect(supervisorPVC.Annotations).To(gomega.HaveKeyWithValue(common.AnnKeyLinkedCloneFallback, "true"))
		}
		verifyFallbackVolumeOperations(ctx, admin, client, snapshots, class, namespace, clone.Name, snapshot)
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
		sourceSnapshot := GetAndExpectStringEnvVar("LINKED_CLONE_FALLBACK_UPGRADE_SNAPSHOT")
		admin, client := initializeClusterClientsByUserRoles(f.ClientSet)
		snapshots, class := fallbackSnapshotClient(ctx, f)
		verifyFallbackVolume(ctx, admin, client, namespace, claim, true)
		verifyFallbackVolumeOperations(ctx, admin, client, snapshots, class, namespace, claim, sourceSnapshot)
	})
})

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
	classes := snapshots.SnapshotV1().VolumeSnapshotClasses()
	class, err := classes.Create(ctx, getVolumeSnapshotClassSpec(snapv1.VolumeSnapshotContentDelete, nil),
		metav1.CreateOptions{})
	framework.ExpectNoError(err)
	ginkgo.DeferCleanup(classes.Delete, class.Name, metav1.DeleteOptions{})
	return snapshots, class.Name
}

func createFallbackTestSnapshot(ctx context.Context, client *snapclient.Clientset,
	namespace, class, pvc string) string {
	snapshots := client.SnapshotV1().VolumeSnapshots(namespace)
	snapshot, err := snapshots.Create(ctx, getVolumeSnapshotSpec(namespace, class, pvc), metav1.CreateOptions{})
	framework.ExpectNoError(err)
	ginkgo.DeferCleanup(func(ctx context.Context) {
		err := snapshots.Delete(ctx, snapshot.Name, metav1.DeleteOptions{})
		if !apierrors.IsNotFound(err) {
			framework.ExpectNoError(err)
		}
	})
	_, err = waitForVolumeSnapshotReadyToUse(*client, ctx, namespace, snapshot.Name)
	framework.ExpectNoError(err)
	return snapshot.Name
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
	snapshots *snapclient.Clientset, class, namespace, claim, sourceSnapshot string) {
	err := snapshots.SnapshotV1().VolumeSnapshots(namespace).Delete(ctx, sourceSnapshot, metav1.DeleteOptions{})
	framework.ExpectNoError(err)
	framework.ExpectNoError(waitForVolumeSnapshotToBeDeleted(ctx, snapshots, namespace, sourceSnapshot))
	claims := client.CoreV1().PersistentVolumeClaims(namespace)
	pvc, err := claims.Get(ctx, claim, metav1.GetOptions{})
	framework.ExpectNoError(err)
	size := pvc.Spec.Resources.Requests[v1.ResourceStorage]
	size.Add(resource.MustParse("1Gi"))
	pvc, err = expandPVCSize(pvc, size, client)
	framework.ExpectNoError(err)
	framework.ExpectNoError(waitForPvResizeForGivenPvc(pvc, admin, totalResizeWaitPeriod))
	newSnapshot := createFallbackTestSnapshot(ctx, snapshots, namespace, class, claim)
	_, err = claims.Create(ctx, fallbackClaimSpec(*pvc.Spec.StorageClassName, size, newSnapshot),
		metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
	framework.ExpectNoError(err, "linked clone admission from a snapshot of the fallback volume")
}
