/*
Copyright 2022 The Kubernetes Authors.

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
	"sort"
	"strings"

	snapV1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	snapclient "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/vmware/govmomi/object"
	"golang.org/x/crypto/ssh"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/kubernetes/test/e2e/framework"
	fssh "k8s.io/kubernetes/test/e2e/framework/ssh"
	fss "k8s.io/kubernetes/test/e2e/framework/statefulset"
	"k8s.io/utils/strings/slices"
	"sigs.k8s.io/vsphere-csi-driver/v3/tests/e2e/logsafe"
)

// govc login cmd
func govcLoginCmd() string {
	loginCmd := "export GOVC_INSECURE=1;"
	loginCmd += fmt.Sprintf("export GOVC_URL='https://%s:%s@%s:%s';",
		e2eVSphere.Config.Global.User, e2eVSphere.Config.Global.Password,
		vcAddress, defaultVcAdminPortNum)
	return loginCmd
}

/*
getTopologyLevel5ClusterGroupNames method is used to fetch list of cluster available
in level-5 testbed
*/
func getTopologyLevel5ClusterGroupNames(masterIp string, sshClientConfig *ssh.ClientConfig,
	dataCenter []*object.Datacenter, clientIndex int) ([]string, error) {
	var clusterList, clusList, clusFolderTemp, clusterGroupRes []string
	var clusterFolderName string
	var clusterFolder, clusterGroup, cluster string

	for i := 0; i < len(dataCenter); i++ {
		if !multivc {
			clusterFolder = govcLoginCmd() + "govc ls " + dataCenter[i].InventoryPath
		} else {
			clusterFolder = govcLoginCmdForMultiVC(clientIndex) + "govc ls " + dataCenter[i].InventoryPath
		}
		framework.Logf("cmd: %s ", logsafe.Cmd(clusterFolder))
		clusterFolderNameResult, err := sshExec(sshClientConfig, masterIp, clusterFolder)
		if err != nil && clusterFolderNameResult.Code != 0 {
			fssh.LogResult(clusterFolderNameResult)
			return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(clusterFolder), masterIp, err)
		}
		if clusterFolderNameResult.Stdout != "" {
			clusFolderTemp = strings.Split(clusterFolderNameResult.Stdout, "\n")
		}
		for i := 0; i < len(clusFolderTemp)-1; i++ {
			if strings.Contains(clusFolderTemp[i], "host") {
				clusterFolderName = clusFolderTemp[i]
				break
			}
		}
		if !multivc {
			clusterGroup = govcLoginCmd() + "govc ls " + clusterFolderName
		} else {
			clusterGroup = govcLoginCmdForMultiVC(clientIndex) + "govc ls " + clusterFolderName
		}
		framework.Logf("cmd: %s ", logsafe.Cmd(clusterGroup))
		clusterGroupResult, err := sshExec(sshClientConfig, masterIp, clusterGroup)
		if err != nil && clusterGroupResult.Code != 0 {
			fssh.LogResult(clusterGroupResult)
			return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(clusterGroup), masterIp, err)
		}
		if clusterGroupResult.Stdout != "" {
			clusterGroupRes = strings.Split(clusterGroupResult.Stdout, "\n")
		}
		if !multivc {
			/* Reading the topology setup type (Level 2 or Level 5), and based on the selected setup type,
			fetching the list of clusters */
			topologySetupType := GetAndExpectStringEnvVar(envTopologySetupType)

			if topologySetupType == "Level2" {
				var clusterRes []string
				for _, str := range clusterGroupRes {
					if str != "" {
						clusterRes = append(clusterRes, str)
					}
				}
				sort.Strings(clusterRes)
				return clusterRes, nil
			} else if topologySetupType == "Level5" {
				cluster = govcLoginCmd() + "govc ls " + clusterGroupRes[0] + " | sort"
				framework.Logf("cmd: %s ", logsafe.Cmd(cluster))
				clusterResult, err := sshExec(sshClientConfig, masterIp, cluster)
				if err != nil && clusterResult.Code != 0 {
					fssh.LogResult(clusterResult)
					return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
						logsafe.Cmd(cluster), masterIp, err)
				}
				if clusterResult.Stdout != "" {
					clusListTemp := strings.Split(clusterResult.Stdout, "\n")
					clusList = append(clusList, clusListTemp...)
				}
				for i := 0; i < len(clusList)-1; i++ {
					clusterList = append(clusterList, clusList[i])
				}
				clusList = nil
			}
		} else {
			return clusterGroupRes, nil
		}
	}
	return clusterList, nil

}

/*
attachTagToPreferredDatastore method is used to attach the  preferred tag to the
datastore chosen for volume provisioning
*/
func attachTagToPreferredDatastore(masterIp string, sshClientConfig *ssh.ClientConfig,
	datastore string, tagName string, clientIndexForMultiVC int) error {
	var attachTagCat string
	if !multivc {
		attachTagCat = govcLoginCmd() +
			"govc tags.attach -c " + preferredDSCat + " " + tagName + " " + "'" + datastore + "'"
		framework.Logf("cmd to attach tag to preferred datastore: %s ", logsafe.Cmd(attachTagCat))
		attachTagCatRes, err := sshExec(sshClientConfig, masterIp, attachTagCat)
		if err != nil && attachTagCatRes.Code != 0 {
			fssh.LogResult(attachTagCatRes)
			return fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(attachTagCat), masterIp, err)
		}
		return nil
	} else {
		attachTagCat = govcLoginCmdForMultiVC(clientIndexForMultiVC) +
			"govc tags.attach -c " + preferredDSCat + " " + tagName + " " + "'" + datastore + "'"
		framework.Logf("cmd to attach tag to preferred datastore: %s ", logsafe.Cmd(attachTagCat))
		attachTagCatRes, err := sshExec(sshClientConfig, masterIp, attachTagCat)
		if err != nil && attachTagCatRes.Code != 0 {
			fssh.LogResult(attachTagCatRes)
			return fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(attachTagCat), masterIp, err)
		}
		return nil
	}
}

/* detachTagCreatedOnPreferredDatastore is used to detach the tag created on preferred datastore */
func detachTagCreatedOnPreferredDatastore(masterIp string, sshClientConfig *ssh.ClientConfig,
	datastore string, tagName string, clientIndex int) error {
	var detachTagCat string
	if !multivc {
		detachTagCat = govcLoginCmd() +
			"govc tags.detach -c " + preferredDSCat + " " + tagName + " " + "'" + datastore + "'"

	} else {
		detachTagCat = govcLoginCmdForMultiVC(clientIndex) +
			"govc tags.detach -c " + preferredDSCat + " " + tagName + " " + "'" + datastore + "'"
	}
	framework.Logf("cmd to detach the tag assigned to preferred datastore: %s ", logsafe.Cmd(detachTagCat))
	detachTagCatRes, err := sshExec(sshClientConfig, masterIp, detachTagCat)
	if err != nil && detachTagCatRes.Code != 0 {
		fssh.LogResult(detachTagCatRes)
		return fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
			logsafe.Cmd(detachTagCat), masterIp, err)
	}
	return nil
}

/*
getListOfSharedDatastoresBetweenVMs method is used to fetch the list of datatsores shared between
node vms or shared across entire k8s cluster
*/
func getListOfSharedDatastoresBetweenVMs(masterIp string, sshClientConfig *ssh.ClientConfig,
	dataCenter []*object.Datacenter) (map[string]string, error) {
	var clusFolderTemp []string
	var clusterFolderName string
	shareddatastoreListMap := make(map[string]string)
	for i := 0; i < len(dataCenter); i++ {
		clusterFolder := govcLoginCmd() + "govc ls " + dataCenter[i].InventoryPath
		framework.Logf("cmd: %s ", logsafe.Cmd(clusterFolder))
		clusterFolderNameResult, err := sshExec(sshClientConfig, masterIp, clusterFolder)
		if err != nil && clusterFolderNameResult.Code != 0 {
			fssh.LogResult(clusterFolderNameResult)
			return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(clusterFolder), masterIp, err)
		}
		if clusterFolderNameResult.Stdout != "" {
			clusFolderTemp = strings.Split(clusterFolderNameResult.Stdout, "\n")
		}
		for i := 0; i < len(clusFolderTemp)-1; i++ {
			if strings.Contains(clusFolderTemp[i], "vm") {
				clusterFolderName = clusFolderTemp[i]
				break
			}
		}
	}
	listOfSharedDatastores := govcLoginCmd() +
		"govc ls " + clusterFolderName + " | xargs -n1 -I% govc object.collect -s % summary.runtime.host | " +
		"xargs govc datastore.info -H | grep 'Path\\|URL' | tr -s [:space:]"
	framework.Logf("cmd for fetching list of shared datastores: %s ", logsafe.Cmd(listOfSharedDatastores))
	result, err := sshExec(sshClientConfig, masterIp, listOfSharedDatastores)
	if err != nil && result.Code != 0 {
		fssh.LogResult(result)
		return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
			logsafe.Cmd(listOfSharedDatastores), masterIp, err)
	}
	sharedDatastoreList := strings.Split(result.Stdout, "\n")
	for i := 0; i < len(sharedDatastoreList)-1; i = i + 2 {
		key := strings.ReplaceAll(sharedDatastoreList[i], " Path: ", "")
		value := strings.ReplaceAll(sharedDatastoreList[i+1], " URL: ", "")
		shareddatastoreListMap[key] = value
	}
	return shareddatastoreListMap, nil
}

/*
getListOfDatastoresByClusterName method is used to fetch the list of datastores accessible to
specific cluster
*/
func getListOfDatastoresByClusterName(masterIp string, sshClientConfig *ssh.ClientConfig,
	cluster string, clientIndexForVC int) (map[string]string, error) {
	ClusterdatastoreListMap := make(map[string]string)
	var datastoreListByCluster string
	if !multivc {
		datastoreListByCluster = govcLoginCmd() +
			"govc object.collect -s -d ' ' " + cluster + " host | xargs govc datastore.info -H | " +
			"grep 'Path\\|URL' | tr -s [:space:]"
	} else {
		datastoreListByCluster = govcLoginCmdForMultiVC(clientIndexForVC) +
			"govc object.collect -s -d ' ' " + cluster + " host | xargs govc datastore.info -H | " +
			"grep 'Path\\|URL' | tr -s [:space:]"
	}
	framework.Logf("cmd : %s ", logsafe.Cmd(datastoreListByCluster))
	result, err := sshExec(sshClientConfig, masterIp, datastoreListByCluster)
	if err != nil && result.Code != 0 {
		fssh.LogResult(result)
		return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
			logsafe.Cmd(datastoreListByCluster), masterIp, err)
	}
	datastoreList := strings.Split(result.Stdout, "\n")
	for i := 0; i < len(datastoreList)-1; i = i + 2 {
		key := strings.ReplaceAll(datastoreList[i], " Path: ", "")
		value := strings.ReplaceAll(datastoreList[i+1], " URL: ", "")
		ClusterdatastoreListMap[key] = value
	}

	return ClusterdatastoreListMap, nil
}

/*
verifyVolumeProvisioningForStatefulSet is used to check whether the volume is provisioned on the
chosen preferred datastore or not for statefulsets
*/
func verifyVolumeProvisioningForStatefulSet(ctx context.Context,
	client clientset.Interface, statefulset *appsv1.StatefulSet,
	namespace string, datastoreNames []string, datastoreListMap map[string]string,
	multipleAllowedTopology bool, parallelStatefulSetCreation bool, multiVCDsUrls []string) error {
	counter := 0
	stsPodCount := 0
	var err error
	var dsUrls []string
	var ssPodsBeforeScaleDown *v1.PodList
	if parallelStatefulSetCreation {
		ssPodsBeforeScaleDown = GetListOfPodsInSts(client, statefulset)
	} else {
		ssPodsBeforeScaleDown, err = fss.GetPodList(ctx, client, statefulset)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}
	stsPodCount = len(ssPodsBeforeScaleDown.Items)
	if !multivc {
		for i := 0; i < len(datastoreNames); i++ {
			if val, ok := datastoreListMap[datastoreNames[i]]; ok {
				dsUrls = append(dsUrls, val)
			}
		}
	}
	for _, sspod := range ssPodsBeforeScaleDown.Items {
		_, err := client.CoreV1().Pods(namespace).Get(ctx, sspod.Name, metav1.GetOptions{})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		for _, volumespec := range sspod.Spec.Volumes {
			var isPreferred bool
			if volumespec.PersistentVolumeClaim != nil {
				pv := getPvFromClaim(client, statefulset.Namespace, volumespec.PersistentVolumeClaim.ClaimName)
				if !multivc {
					isPreferred = e2eVSphere.verifyPreferredDatastoreMatch(pv.Spec.CSI.VolumeHandle, dsUrls)
					if isPreferred {
						framework.Logf("volume %s is created on preferred datastore %v", pv.Spec.CSI.VolumeHandle, dsUrls)
						counter = counter + 1
					}
				} else {
					isPreferred = multiVCe2eVSphere.verifyPreferredDatastoreMatchInMultiVC(pv.Spec.CSI.VolumeHandle,
						multiVCDsUrls)
					if isPreferred {
						framework.Logf("volume %s is created on preferred datastore %v", pv.Spec.CSI.VolumeHandle,
							multiVCDsUrls)
						counter = counter + 1
					}
				}

			}
		}
	}
	if len(datastoreNames) == 1 && counter != stsPodCount && !multipleAllowedTopology {
		return fmt.Errorf("volume is provisioned on the wrong datastore")
	} else if len(datastoreNames) == 2 && counter != stsPodCount && !multipleAllowedTopology {
		return fmt.Errorf("volume is provisioned on the wrong datastore")
	} else if len(datastoreNames) == 3 && counter != stsPodCount && !multipleAllowedTopology {
		return fmt.Errorf("volume is provisioned on the wrong datastore")
	} else if len(datastoreNames) == 4 && counter != stsPodCount && !multipleAllowedTopology {
		return fmt.Errorf("volume is provisioned on the wrong datastore")
	} else if counter != stsPodCount && multipleAllowedTopology && counter != 0 {
		framework.Logf("Few volume is provisioned on some other datastore due to multiple " +
			"allowed topology set or no topology set in the Storage Class")
	}
	return nil
}

/*
verifyVolumeProvisioningForStandalonePods is used to check whether the volume is provisioned on the
chosen preferred datastore or not for standalone pods
*/
func verifyVolumeProvisioningForStandalonePods(client clientset.Interface, pod *v1.Pod,
	datastoreNames []string, datastoreListMap map[string]string, multiVCDsUrls []string) {
	var flag bool = false
	var dsUrls []string
	for i := 0; i < len(datastoreNames); i++ {
		if val, ok := datastoreListMap[datastoreNames[i]]; ok {
			dsUrls = append(dsUrls, val)
		}
	}
	for _, volumespec := range pod.Spec.Volumes {
		if volumespec.PersistentVolumeClaim != nil {
			pv := getPvFromClaim(client, pod.Namespace, volumespec.PersistentVolumeClaim.ClaimName)
			if !multivc {
				isPreferred := e2eVSphere.verifyPreferredDatastoreMatch(pv.Spec.CSI.VolumeHandle, dsUrls)
				if isPreferred {
					framework.Logf("volume %s is created on preferred datastore %v", pv.Spec.CSI.VolumeHandle, dsUrls)
					flag = true
				}
			} else {
				isPreferred := multiVCe2eVSphere.verifyPreferredDatastoreMatchInMultiVC(pv.Spec.CSI.VolumeHandle, multiVCDsUrls)
				if isPreferred {
					framework.Logf("volume %s is created on preferred datastore %v", pv.Spec.CSI.VolumeHandle, multiVCDsUrls)
					flag = true
				}
			}
		}
	}
	if !flag {
		gomega.Expect(flag).To(gomega.BeTrue(), "Volume is not provisioned on the preferred datastore")
	}
}

/*
tagSameDatastoreAsPreferenceToDifferentRacks method is used to assign same preferred datatsore
to another racks or clusters available in a testbed
*/
func tagSameDatastoreAsPreferenceToDifferentRacks(masterIp string, sshClientConfig *ssh.ClientConfig, zoneValue string,
	itr int, datastoreNames []string) error {
	i := 0
	for j := 0; j < len(datastoreNames); j++ {
		i = i + 1
		err := attachTagToPreferredDatastore(masterIp, sshClientConfig, datastoreNames[j], zoneValue, 0)
		if err != nil {
			return err
		}
		if i == itr {
			break
		}
	}
	return nil
}

/*
tagPreferredDatastore method is used to tag the datastore which is chosen for volume provisioning
*/
func tagPreferredDatastore(masterIp string, sshClientConfig *ssh.ClientConfig, zoneValue string, itr int,
	datastoreListMap map[string]string, datastoreNames []string, clientIndex int) ([]string, error) {
	var preferredDatastorePaths []string
	var err error
	i := 0
	if datastoreNames == nil {
		for dsName := range datastoreListMap {
			i = i + 1
			preferredDatastorePaths = append(preferredDatastorePaths, dsName)
			err = attachTagToPreferredDatastore(masterIp, sshClientConfig, dsName, zoneValue, clientIndex)
			if err != nil {
				return preferredDatastorePaths, err
			}
			if i == itr {
				break
			}
		}
	}
	if datastoreNames != nil {
		for dsName := range datastoreListMap {
			if !slices.Contains(datastoreNames, dsName) {
				preferredDatastorePaths = append(preferredDatastorePaths, dsName)
				err = attachTagToPreferredDatastore(masterIp, sshClientConfig, dsName, zoneValue, clientIndex)
				if err != nil {
					return preferredDatastorePaths, err
				}
				i = i + 1
			}
			if i == itr {
				break
			}
		}
	}
	return preferredDatastorePaths, nil
}

// restartCSIDriver method restarts the csi driver
func restartCSIDriver(ctx context.Context, client clientset.Interface, namespace string,
	csiReplicas int32) (bool, error) {
	isServiceStopped, err := stopCSIPods(ctx, client, namespace)
	if err != nil {
		return isServiceStopped, err
	}
	isServiceStarted, err := startCSIPods(ctx, client, csiReplicas, namespace)
	if err != nil {
		return isServiceStarted, err
	}
	return true, nil
}

/*
setPreferredDatastoreTimeInterval method is used to set the time interval at which preferred
datastores are refreshed in the environment
*/
func setPreferredDatastoreTimeInterval(client clientset.Interface, ctx context.Context,
	csiNamespace string, csiReplicas int32) {

	var modifiedConf string
	var vsphereCfg e2eTestConfig

	// read current secret
	currentSecret, err := client.CoreV1().Secrets(csiNamespace).Get(ctx, configSecret, metav1.GetOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	// read original conf
	originalConf := string(currentSecret.Data[vSphereCSIConf])

	if !multivc {
		vsphereCfg, err = readConfigFromSecretString(originalConf)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	} else {
		vsphereCfg, err = readVsphereConfCredentialsInMultiVcSetup(originalConf)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}

	if vsphereCfg.Global.CSIFetchPreferredDatastoresIntervalInMin == 0 {
		vsphereCfg.Global.CSIFetchPreferredDatastoresIntervalInMin = preferredDatastoreRefreshTimeInterval
		if !multivc {
			modifiedConf, err = writeConfigToSecretString(vsphereCfg)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			ginkgo.By("Updating the secret to reflect new changes")
			currentSecret.Data[vSphereCSIConf] = []byte(modifiedConf)
			_, err = client.CoreV1().Secrets(csiNamespace).Update(ctx, currentSecret, metav1.UpdateOptions{})
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		} else {
			err = writeNewDataAndUpdateVsphereConfSecret(client, ctx, csiNamespace, vsphereCfg)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}

		// restart csi driver
		restartSuccess, err := restartCSIDriver(ctx, client, csiNamespace, csiReplicas)
		gomega.Expect(restartSuccess).To(gomega.BeTrue(), "csi driver restart not successful")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}
}

/*
getNonSharedDatastoresInCluster method is used to fetch the datatsore which is accessible
only to specific cluster and not shared with any other clusters
*/
func getNonSharedDatastoresInCluster(ClusterdatastoreListMap map[string]string,
	shareddatastoreListMap map[string]string) map[string]string {
	NonShareddatastoreListMap := make(map[string]string)
	for ClusterDsName, clusterDsVal := range ClusterdatastoreListMap {
		if _, ok := shareddatastoreListMap[ClusterDsName]; ok {
		} else {
			NonShareddatastoreListMap[ClusterDsName] = clusterDsVal
		}
	}
	return NonShareddatastoreListMap
}

// deleteTagCreatedForPreferredDatastore method is used to delete the tag created on preferred datastore
func deleteTagCreatedForPreferredDatastore(masterIp string, sshClientConfig *ssh.ClientConfig,
	tagName []string) error {
	var deleteTagCat string
	for i := 0; i < len(tagName); i++ {
		if !multivc {
			deleteTagCat = govcLoginCmd() + "govc tags.rm -f -c " + preferredDSCat + " " + tagName[i]
		} else {
			deleteTagCat = govcLoginCmdForMultiVC(i) + "govc tags.rm -f -c " + preferredDSCat + " " + tagName[i]
		}
		framework.Logf("Deleting tag created for preferred datastore: %s ", logsafe.Cmd(deleteTagCat))
		deleteTagCatRes, err := sshExec(sshClientConfig, masterIp, deleteTagCat)
		if err != nil && deleteTagCatRes.Code != 0 {
			fssh.LogResult(deleteTagCatRes)
			return fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(deleteTagCat), masterIp, err)
		}
	}
	return nil
}

// createTagForPreferredDatastore method is used to create tag required for choosing preferred datastore
func createTagForPreferredDatastore(masterIp string, sshClientConfig *ssh.ClientConfig,
	tagName []string) error {
	var createTagCat string
	for i := 0; i < len(tagName); i++ {
		if !multivc {
			createTagCat = govcLoginCmd() +
				"govc tags.create -d '" + preferredTagDesc + "' -c " + preferredDSCat + " " + tagName[i]
		} else {
			createTagCat = govcLoginCmdForMultiVC(i) +
				"govc tags.create -d '" + preferredTagDesc + "' -c " + preferredDSCat + " " + tagName[i]
			framework.Logf("%q", logsafe.Cmd(createTagCat))
		}
		framework.Logf("Creating tag for preferred datastore: %s ", logsafe.Cmd(createTagCat))
		createTagCatRes, err := sshExec(sshClientConfig, masterIp, createTagCat)
		if err != nil && createTagCatRes.Code != 0 {
			fssh.LogResult(createTagCatRes)
			return fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(createTagCat), masterIp, err)
		}
	}
	return nil
}

/*
createSnapshotClassAndVolSnapshot util method is used to create volume snapshot class,
volume snapshot and to verify if volume snapshot has created or not
*/
func createSnapshotClassAndVolSnapshot(ctx context.Context, snapc *snapclient.Clientset,
	namespace string, pvclaim *v1.PersistentVolumeClaim,
	volHandle string, stsPvc bool) (*snapV1.VolumeSnapshot, *snapV1.VolumeSnapshotClass, string) {

	framework.Logf("Create volume snapshot class")
	volumeSnapshotClass, err := snapc.SnapshotV1().VolumeSnapshotClasses().Create(ctx,
		getVolumeSnapshotClassSpec(snapV1.DeletionPolicy("Delete"), nil), metav1.CreateOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	framework.Logf("Create a volume snapshot")
	volumeSnapshot, err := snapc.SnapshotV1().VolumeSnapshots(namespace).Create(ctx,
		getVolumeSnapshotSpec(namespace, volumeSnapshotClass.Name, pvclaim.Name), metav1.CreateOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	framework.Logf("Verify volume snapshot is created")
	volumeSnapshot, err = waitForVolumeSnapshotReadyToUse(*snapc, ctx, namespace, volumeSnapshot.Name)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	if !stsPvc {
		gomega.Expect(volumeSnapshot.Status.RestoreSize.Cmp(resource.MustParse(diskSize))).To(gomega.BeZero())
	}
	if stsPvc {
		gomega.Expect(volumeSnapshot.Status.RestoreSize.Cmp(resource.MustParse("1Gi"))).To(gomega.BeZero())
	}

	framework.Logf("Verify volume snapshot content is created")
	snapshotContent, err := snapc.SnapshotV1().VolumeSnapshotContents().Get(ctx,
		*volumeSnapshot.Status.BoundVolumeSnapshotContentName, metav1.GetOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(*snapshotContent.Status.ReadyToUse).To(gomega.BeTrue())

	framework.Logf("Get volume snapshot ID from snapshot handle")
	snapshothandle := *snapshotContent.Status.SnapshotHandle
	snapshotId := strings.Split(snapshothandle, "+")[1]

	framework.Logf("Query CNS and check the volume snapshot entry")
	err = verifySnapshotIsCreatedInCNS(volHandle, snapshotId)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return volumeSnapshot, volumeSnapshotClass, snapshotId
}

/*
performCleanUpForSnapshotCreated util method is used to perfomr cleanup for volume
snapshot class, volume snapshot created for pvc post testcase completion
*/
func performCleanUpForSnapshotCreated(ctx context.Context, snapc *snapclient.Clientset,
	namespace string, volHandle string, volumeSnapshot *snapV1.VolumeSnapshot, snapshotId string,
	volumeSnapshotClass *snapV1.VolumeSnapshotClass, pandoraSyncWaitTime int) {

	framework.Logf("Delete volume snapshot and verify the snapshot content is deleted")
	deleteVolumeSnapshotWithPandoraWait(ctx, snapc, namespace, volumeSnapshot.Name, pandoraSyncWaitTime)

	framework.Logf("Wait till the volume snapshot is deleted")
	err := waitForVolumeSnapshotContentToBeDeleted(*snapc, ctx, *volumeSnapshot.Status.BoundVolumeSnapshotContentName)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	framework.Logf("Verify snapshot entry is deleted from CNS")
	err = verifySnapshotIsDeletedInCNS(volHandle, snapshotId)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	framework.Logf("Deleting volume snapshot Again to check Not found error")
	deleteVolumeSnapshotWithPandoraWait(ctx, snapc, namespace, volumeSnapshot.Name, pandoraSyncWaitTime)

	framework.Logf("Deleting volume snapshot class")
	err = snapc.SnapshotV1().VolumeSnapshotClasses().Delete(ctx, volumeSnapshotClass.Name, metav1.DeleteOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

/*
powerOffPreferredDatastore method is used to put preferred datastore in power off or
inaccessible state
*/
func powerOffPreferredDatastore(ctx context.Context, opName string, dsNameToPowerOff string) string {
	dsName := ""
	for _, dsInfo := range tbinfo.datastores {
		if strings.Contains(dsInfo["vmName"], dsNameToPowerOff) {
			dsName = dsInfo["vmName"]
			err := datatoreOperations(tbinfo.user, tbinfo.location, tbinfo.podname, dsName, opName)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			err = waitForHostToBeDown(ctx, dsInfo["ip"])
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			break
		}
	}
	return dsName
}

/*
powerOnPreferredDatastore method is used to put preferred datastore in power on or
accessible state
*/
func powerOnPreferredDatastore(datastoreToPowerOn string, opName string) {
	err := datatoreOperations(tbinfo.user, tbinfo.location, tbinfo.podname, datastoreToPowerOn, opName)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	for _, dsInfo := range tbinfo.datastores {
		if strings.Contains(dsInfo["vmName"], datastoreToPowerOn) {
			err = waitForHostToBeUp(dsInfo["ip"])
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			break
		}
	}
}

/* fetchWorkerNodeVms fetches the list of vms */
func fetchWorkerNodeVms(masterIp string, sshClientConfig *ssh.ClientConfig, dataCenter []*object.Datacenter,
	workerNodeAlias string, itr int) ([]string, error) {
	var clusFolderTemp []string
	var clusterFolderName string
	var clusterFolder string
	var k8svMList []string
	var listWokerVms string
	var listvCLSVms string

	for i := 0; i < len(dataCenter); i++ {
		if !multivc {
			clusterFolder = govcLoginCmd() + "govc ls " + dataCenter[i].InventoryPath
		} else {
			clusterFolder = govcLoginCmdForMultiVC(itr) + "govc ls " + dataCenter[i].InventoryPath
		}
		clusterFolderNameResult, err := sshExec(sshClientConfig, masterIp, clusterFolder)
		if err != nil && clusterFolderNameResult.Code != 0 {
			fssh.LogResult(clusterFolderNameResult)
			return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(clusterFolder), masterIp, err)
		}
		if clusterFolderNameResult.Stdout != "" {
			clusFolderTemp = strings.Split(clusterFolderNameResult.Stdout, "\n")
		}
		for i := 0; i < len(clusFolderTemp)-1; i++ {
			if strings.Contains(clusFolderTemp[i], "vm") {
				clusterFolderName = clusFolderTemp[i]
				break
			}
		}
		if !multivc {
			listWokerVms = govcLoginCmd() + "govc ls " + clusterFolderName + " | grep " +
				workerNodeAlias + "-.*worker"
		} else {
			listWokerVms = govcLoginCmdForMultiVC(itr) + "govc ls " + clusterFolderName + " | grep " +
				workerNodeAlias + "-.*worker"
		}
		framework.Logf("cmd : %s ", logsafe.Cmd(listWokerVms))
		result, err := sshExec(sshClientConfig, masterIp, listWokerVms)
		if err != nil && result.Code != 0 {
			fssh.LogResult(result)
			return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(listWokerVms), masterIp, err)
		}
		vMList := strings.Split(result.Stdout, "\n")
		for i := 0; i < len(vMList)-1; i++ {
			k8svMList = append(k8svMList, vMList[i])
		}
		if !multivc {
			listvCLSVms = govcLoginCmd() + "govc ls " + clusterFolderName + "/vCLS"
		} else {
			listvCLSVms = govcLoginCmdForMultiVC(itr) + "govc ls " + clusterFolderName + "/vCLS"
		}
		framework.Logf("cmd : %s ", logsafe.Cmd(listvCLSVms))
		listvCLSVmsRes, err := sshExec(sshClientConfig, masterIp, listvCLSVms)
		if err != nil && listvCLSVmsRes.Code != 0 {
			fssh.LogResult(listvCLSVmsRes)
			return nil, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(listvCLSVms), masterIp, err)
		}
		vCLSVMList := strings.Split(listvCLSVmsRes.Stdout, "\n")
		for i := 0; i < len(vCLSVMList)-1; i++ {
			k8svMList = append(k8svMList, vCLSVMList[i])
		}
	}
	return k8svMList, nil
}

/*
migrateVmsFromDatastore method is use to migrate the vms to destination preferred datastore
*/
func migrateVmsFromDatastore(masterIp string, sshClientConfig *ssh.ClientConfig,
	destDatastore string, vMsToMigrate []string, itr int) (bool, error) {
	var migrateVm string
	for i := 0; i < len(vMsToMigrate); i++ {
		if !multivc {
			migrateVm = govcLoginCmd() + "govc vm.migrate -ds " + destDatastore + " " +
				vMsToMigrate[i]
		} else if topologyFeature == topologyDomainIsolation {
			// get datacenter name
			dcName := GetAndExpectStringEnvVar(datacenter)
			// get vm migration user credentials
			username := GetAndExpectStringEnvVar(vmMigrationUserName)
			password := GetAndExpectStringEnvVar(vmMigrationUserPwd)

			loginCmd := "export GOVC_INSECURE=1;"
			loginCmd += fmt.Sprintf("export GOVC_URL='https://%s:%s@%s:%s';",
				username, password,
				e2eVSphere.Config.Global.VCenterHostname, defaultVcAdminPortNum)

			migrateVm = loginCmd + "export GOVC_DATACENTER=" + dcName + ";govc vm.migrate -ds " + destDatastore + " " +
				vMsToMigrate[i]
		} else {
			migrateVm = govcLoginCmdForMultiVC(itr) + "govc vm.migrate -ds " + destDatastore + " " +
				vMsToMigrate[i]
		}
		framework.Logf("cmd : %s ", logsafe.Cmd(migrateVm))
		migrateVmRes, err := sshExec(sshClientConfig, masterIp, migrateVm)
		if err != nil && migrateVmRes.Code != 0 {
			fssh.LogResult(migrateVmRes)
			return false, fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(migrateVm), masterIp, err)
		}
	}
	return true, nil
}

/*
preferredDatastoreInMaintenanceMode method is use to put preferred datastore in
maintenance mode
*/
func preferredDatastoreInMaintenanceMode(masterIp string, sshClientConfig *ssh.ClientConfig,
	dataCenter []*object.Datacenter, datastoreName string, itr int) error {
	var enableDrsModeCmd string
	var putDatastoreInMMmodeCmd string
	for i := 0; i < len(dataCenter); i++ {
		if !multivc {
			enableDrsModeCmd = govcLoginCmd() + "govc datastore.cluster.change -drs-mode automated"
		} else {
			enableDrsModeCmd = govcLoginCmdForMultiVC(itr) + "govc datastore.cluster.change -drs-mode automated"
		}
		framework.Logf("Enable drs mode: %s ", logsafe.Cmd(enableDrsModeCmd))
		enableDrsMode, err := sshExec(sshClientConfig, masterIp, enableDrsModeCmd)
		if err != nil && enableDrsMode.Code != 0 {
			fssh.LogResult(enableDrsMode)
			return fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(enableDrsModeCmd), masterIp, err)
		}
		if !multivc {
			putDatastoreInMMmodeCmd = govcLoginCmd() +
				"govc datastore.maintenance.enter -ds " + datastoreName
		} else {
			putDatastoreInMMmodeCmd = govcLoginCmdForMultiVC(itr) +
				"govc datastore.maintenance.enter -ds " + datastoreName
		}
		framework.Logf("Enable drs mode: %s ", logsafe.Cmd(putDatastoreInMMmodeCmd))
		putDatastoreInMMmodeRes, err := sshExec(sshClientConfig, masterIp, putDatastoreInMMmodeCmd)
		if err != nil && putDatastoreInMMmodeRes.Code != 0 {
			fssh.LogResult(putDatastoreInMMmodeRes)
			return fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
				logsafe.Cmd(putDatastoreInMMmodeCmd), masterIp, err)
		}
	}
	return nil
}

/*
exitDatastoreFromMaintenanceMode method is use to exit preferred datastore from
maintenance mode
*/
func exitDatastoreFromMaintenanceMode(masterIp string, sshClientConfig *ssh.ClientConfig,
	datastoreName string, itr int) error {
	var exitMmMode string
	if !multivc {
		exitMmMode = govcLoginCmd() +
			" govc datastore.maintenance.exit -ds " + datastoreName
	} else {
		exitMmMode = govcLoginCmdForMultiVC(itr) +
			" govc datastore.maintenance.exit -ds " + datastoreName
	}
	framework.Logf("Exit maintenance mode: %s ", logsafe.Cmd(exitMmMode))
	exitMmModeMMmodeRes, err := sshExec(sshClientConfig, masterIp, exitMmMode)
	if err != nil && exitMmModeMMmodeRes.Code != 0 {
		fssh.LogResult(exitMmModeMMmodeRes)
		return fmt.Errorf("couldn't execute command: %s on host: %v , error: %s",
			logsafe.Cmd(exitMmMode), masterIp, err)
	}
	return nil
}
