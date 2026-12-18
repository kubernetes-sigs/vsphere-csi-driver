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

package e2e

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/vmware/govmomi/cns"
	cnstypes "github.com/vmware/govmomi/cns/types"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/kubernetes/test/e2e/framework"
	fpv "k8s.io/kubernetes/test/e2e/framework/pv"
	fssh "k8s.io/kubernetes/test/e2e/framework/ssh"
	admissionapi "k8s.io/pod-security-admission/api"

	cnsoperatorv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
	"sigs.k8s.io/vsphere-csi-driver/v3/tests/e2e/logsafe"
)

const (
	// cnsVolumeAffinityCapability is the Supervisor capability that tells CSI the vCenter
	// accepts and returns volume affinity in the CNS volume metadata.
	cnsVolumeAffinityCapability = "supports_cns_volume_affinity"
	// cnsAffinityZoneKey and cnsAffinityHostKey are the keys CNS stores affinity under in
	// the cns.volume_labels table of VCDB, as attribute labels (label_type 2).
	cnsAffinityZoneKey = "vsphere_zone"
	cnsAffinityHostKey = "vsphere_host"
)

var _ = ginkgo.Describe("[csi-supervisor] CNS volume affinity", func() {
	f := framework.NewDefaultFramework("cns-volume-affinity")
	f.NamespacePodSecurityEnforceLevel = admissionapi.LevelPrivileged
	var (
		client            clientset.Interface
		namespace         string
		storagePolicyName string
	)

	ginkgo.BeforeEach(func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if !supervisorCluster {
			ginkgo.Skip("CNS volume affinity is sent only on a Supervisor cluster")
		}
		client = f.ClientSet

		// Check the prerequisites before bootstrap, which asserts on its own environment, so
		// that a testbed without them skips these tests instead of failing them.
		storagePolicyName = GetStringEnvVarOrDefault(envZonalStoragePolicyName, "")
		if storagePolicyName == "" {
			ginkgo.Skip(envZonalStoragePolicyName + " is not set; a zonal storage policy is needed")
		}
		if !isSupervisorCapabilityActivated(ctx, cnsVolumeAffinityCapability) {
			ginkgo.Skip(fmt.Sprintf("Supervisor capability %s is not activated", cnsVolumeAffinityCapability))
		}

		bootstrap()
		namespace = getNamespaceToRunTests(f)
	})

	ginkgo.AfterEach(func() {
		dumpSvcNsEventsOnTestFailure(client, namespace)
	})

	/*
		CNS records the zones of a dynamically provisioned zonal volume.

		Steps:
		1. Create a PVC with a zonal storage policy and wait for it to be Bound.
		2. Read the zones from the PV node affinity.
		3. Verify that the CNS volume metadata returns the same zones in its affinity, and no
		   host, since the volume is not host-local.
		4. Delete the PVC and verify the CNS volume is deleted.
	*/
	ginkgo.It("[csi-supervisor] CNS records the zones of a dynamically provisioned zonal volume",
		ginkgo.Label(p0, block, wcp, vc90), func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			pvcs, pvs := createZonalPVCs(ctx, client, namespace, storagePolicyName, 1)
			defer deletePVCsAndWaitForCnsVolumes(ctx, client, namespace, pvcs, pvs)

			pv := pvs[0]
			volumeID := pv.Spec.CSI.VolumeHandle
			zones := zonesFromPVNodeAffinity(pv)
			gomega.Expect(zones).NotTo(gomega.BeEmpty(), "PV %s has no zone in its node affinity", pv.Name)

			ginkgo.By(fmt.Sprintf("Waiting for CNS to return zones %v for volume %s", zones, volumeID))
			affinity, err := waitForCnsVolumeAffinityZones(ctx, volumeID, zones)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(affinity.Host).To(gomega.BeNil(), "a volume that is not host-local has no host")
		})

	/*
		Full sync restores the zones CNS no longer returns.

		This covers volumes registered before the capability was enabled and a CNS
		database that lost the record: in both, CNS returns no zones while the PV names
		them, and full sync must send them again.

		Steps:
		1. Create 3 PVCs with a zonal storage policy and wait for them to be Bound.
		2. Wait until CNS returns the zones of every volume.
		3. Delete the affinity rows of the volumes from cns.volume_labels in VCDB.
		4. Verify that CNS returns no zones for the volumes.
		5. Trigger full sync.
		6. Verify that CNS returns the zones from the PV node affinity for every volume.
		7. Delete the PVCs and verify the CNS volumes are deleted.
	*/
	ginkgo.It("[csi-supervisor] Full sync restores the zones CNS no longer returns",
		ginkgo.Label(p0, block, wcp, vc90), func() {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			const numberOfPVCs = 3

			pvcs, pvs := createZonalPVCs(ctx, client, namespace, storagePolicyName, numberOfPVCs)
			defer deletePVCsAndWaitForCnsVolumes(ctx, client, namespace, pvcs, pvs)

			volumeIDs := make([]string, 0, len(pvs))
			wantZones := map[string][]string{}
			for _, pv := range pvs {
				volumeID := pv.Spec.CSI.VolumeHandle
				zones := zonesFromPVNodeAffinity(pv)
				gomega.Expect(zones).NotTo(gomega.BeEmpty(), "PV %s has no zone in its node affinity", pv.Name)
				volumeIDs = append(volumeIDs, volumeID)
				wantZones[volumeID] = zones

				ginkgo.By(fmt.Sprintf("Waiting for CNS to return zones %v for volume %s", zones, volumeID))
				_, err := waitForCnsVolumeAffinityZones(ctx, volumeID, zones)
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
			}

			ginkgo.By(fmt.Sprintf("Deleting the affinity of volumes %v from the CNS database", volumeIDs))
			err := deleteCnsVolumeAffinityRows(ctx, volumeIDs)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			for _, volumeID := range volumeIDs {
				affinity, err := getCnsVolumeAffinity(volumeID)
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
				gomega.Expect(affinity).To(gomega.BeNil(),
					"CNS still returns affinity %+v for volume %s after its rows were deleted", affinity, volumeID)
			}

			ginkgo.By("Triggering full sync")
			restConfig := getRestConfigClient()
			cnsOperatorClient, err := k8s.NewClientForGroup(ctx, restConfig, cnsoperatorv1alpha1.GroupName)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			enableFullSyncTriggerFss(ctx, client, csiSystemNamespace, fullSyncFss)
			triggerFullSync(ctx, cnsOperatorClient)

			for _, volumeID := range volumeIDs {
				ginkgo.By(fmt.Sprintf("Verifying full sync restored zones %v for volume %s",
					wantZones[volumeID], volumeID))
				_, err := waitForCnsVolumeAffinityZones(ctx, volumeID, wantZones[volumeID])
				gomega.Expect(err).NotTo(gomega.HaveOccurred())
			}
		})
})

// createZonalPVCs creates count PVCs with the storage class of the zonal storage policy,
// waits for them to be Bound and returns the PVCs and their PVs.
func createZonalPVCs(ctx context.Context, client clientset.Interface, namespace, storagePolicyName string,
	count int) ([]*v1.PersistentVolumeClaim, []*v1.PersistentVolume) {
	storageClass, err := client.StorageV1().StorageClasses().Get(ctx, storagePolicyName, metav1.GetOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "storage class %s not found", storagePolicyName)

	var pvcs []*v1.PersistentVolumeClaim
	for range count {
		pvc, err := createPVC(ctx, client, namespace, nil, "", storageClass, "")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		pvcs = append(pvcs, pvc)
	}
	ginkgo.By(fmt.Sprintf("Waiting for %d PVC(s) to be Bound", len(pvcs)))
	pvs, err := fpv.WaitForPVClaimBoundPhase(ctx, client, pvcs, framework.ClaimProvisionTimeout)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(pvs).To(gomega.HaveLen(len(pvcs)))
	return pvcs, pvs
}

// deletePVCsAndWaitForCnsVolumes deletes the PVCs and waits for their CNS volumes to be
// deleted.
func deletePVCsAndWaitForCnsVolumes(ctx context.Context, client clientset.Interface, namespace string,
	pvcs []*v1.PersistentVolumeClaim, pvs []*v1.PersistentVolume) {
	for _, pvc := range pvcs {
		err := client.CoreV1().PersistentVolumeClaims(namespace).Delete(ctx, pvc.Name, *metav1.NewDeleteOptions(0))
		if !apierrors.IsNotFound(err) {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}
	}
	for _, pv := range pvs {
		err := fpv.WaitForPersistentVolumeDeleted(ctx, client, pv.Name, poll, pollTimeout)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		err = e2eVSphere.waitForCNSVolumeToBeDeleted(pv.Spec.CSI.VolumeHandle)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}
}

// zonesFromPVNodeAffinity returns the sorted, de-duplicated zones named by the PV's
// required node affinity. That is what CSI sends to CNS, and CNS returns zones sorted.
func zonesFromPVNodeAffinity(pv *v1.PersistentVolume) []string {
	if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
		return nil
	}
	var zones []string
	for _, term := range pv.Spec.NodeAffinity.Required.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == v1.LabelTopologyZone && expr.Operator == v1.NodeSelectorOpIn {
				zones = append(zones, expr.Values...)
			}
		}
	}
	slices.Sort(zones)
	return slices.Compact(zones)
}

// getCnsVolumeAffinity returns the affinity CNS returns for the volume, or nil when it
// returns none.
func getCnsVolumeAffinity(volumeID string) (*cnstypes.CnsVolumeAffinity, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	connect(ctx, &e2eVSphere)
	// The shared e2e CNS client sends no vSAN service version, and CNS omits fields newer
	// than the requested version, affinity among them. cns.NewClient negotiates the version.
	cnsClient, err := cns.NewClient(ctx, e2eVSphere.Client.Client)
	if err != nil {
		return nil, err
	}
	result, err := cnsClient.QueryVolume(ctx, &cnstypes.CnsQueryFilter{
		VolumeIds: []cnstypes.CnsVolumeId{{Id: volumeID}},
	})
	if err != nil {
		return nil, err
	}
	if len(result.Volumes) == 0 {
		return nil, fmt.Errorf("volume %s not found in CNS", volumeID)
	}
	return result.Volumes[0].Metadata.Affinity, nil
}

// waitForCnsVolumeAffinityZones waits until CNS returns exactly the given zones for the
// volume and returns the affinity it returned.
func waitForCnsVolumeAffinityZones(ctx context.Context, volumeID string,
	zones []string) (*cnstypes.CnsVolumeAffinity, error) {
	var affinity *cnstypes.CnsVolumeAffinity
	err := wait.PollUntilContextTimeout(ctx, poll, pollTimeout, true, func(ctx context.Context) (bool, error) {
		var err error
		affinity, err = getCnsVolumeAffinity(volumeID)
		if err != nil {
			return false, err
		}
		if affinity == nil {
			framework.Logf("CNS returns no affinity for volume %s yet", volumeID)
			return false, nil
		}
		got := slices.Clone(affinity.Zones)
		slices.Sort(got)
		framework.Logf("CNS returns zones %v for volume %s, want %v", got, volumeID, zones)
		return slices.Equal(got, zones), nil
	})
	if err != nil {
		return nil, fmt.Errorf("CNS did not return zones %v for volume %s: %w", zones, volumeID, err)
	}
	return affinity, nil
}

// deleteCnsVolumeAffinityRows deletes the affinity CNS holds for the volumes from VCDB,
// as if CNS had lost its record. CNS has no API that clears affinity: an update that
// omits a field keeps its value.
func deleteCnsVolumeAffinityRows(ctx context.Context, volumeIDs []string) error {
	quoted := make([]string, 0, len(volumeIDs))
	for _, volumeID := range volumeIDs {
		if strings.ContainsAny(volumeID, `'"\;`) {
			return fmt.Errorf("unexpected volume ID %q", volumeID)
		}
		quoted = append(quoted, "'"+volumeID+"'")
	}
	sql := fmt.Sprintf("DELETE FROM cns.volume_labels WHERE label_type = 2 AND key IN ('%s', '%s') "+
		"AND volume_id IN (%s)", cnsAffinityZoneKey, cnsAffinityHostKey, strings.Join(quoted, ", "))
	cmd := fmt.Sprintf(`/opt/vmware/vpostgres/current/bin/psql -U postgres -d VCDB -c "%s"`, sql)

	ip, port, err := getPortNumAndIP(vcAddress)
	if err != nil {
		return err
	}
	addr := ip + ":" + port
	framework.Logf("Invoking command %v on vCenter host %v", logsafe.Cmd(cmd), addr)
	result, err := logsafe.SSH(ctx, cmd, addr, framework.TestContext.Provider)
	if err != nil || result.Code != 0 {
		fssh.LogResult(result)
		return fmt.Errorf("couldn't execute command %s on vCenter host %v: %v", logsafe.Cmd(cmd), addr, err)
	}
	framework.Logf("Command output: %s", result.Stdout)
	return nil
}

// isSupervisorCapabilityActivated reports whether the capability is activated in the
// supervisor-capabilities CR.
func isSupervisorCapabilityActivated(ctx context.Context, capability string) bool {
	dynamicClient, err := dynamic.NewForConfig(getRestConfigClient())
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gvr := schema.GroupVersionResource{Group: "iaas.vmware.com", Version: "v1alpha1", Resource: "capabilities"}
	capabilities, err := dynamicClient.Resource(gvr).Get(ctx, "supervisor-capabilities", metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	activated, found, err := unstructured.NestedBool(capabilities.Object,
		"status", "supervisor", capability, "activated")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return found && activated
}
