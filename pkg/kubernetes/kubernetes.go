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
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"slices"
	"sort"
	"strconv"
	"time"

	jsonpatch "github.com/evanphx/json-patch/v5"
	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	vmoperatorv1alpha5 "github.com/vmware-tanzu/vm-operator/api/v1alpha5"
	v1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclientset "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/discovery"
	clientset "k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	certutil "k8s.io/client-go/util/cert"
	"k8s.io/client-go/util/retry"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	ccV1beta2 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	apiutils "sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	cr_log "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/go-logr/zapr"

	snapshotterClientSet "github.com/kubernetes-csi/external-snapshotter/client/v8/clientset/versioned"
	storagev1 "k8s.io/api/storage/v1"

	cnsoperatorv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	migrationv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/migration/v1alpha1"
	storagepoolAPIs "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/storagepool"
	wcpcapapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/wcpcapabilities"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis"
	cnsvolumeinfov1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeinfo/v1alpha1"
	cnsvolumeoprequestv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/cnsvolumeoperationrequest/v1alpha1"
	csinodetopologyv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/internalapis/csinodetopology/v1alpha1"
)

const (
	timeout  = 60 * time.Second
	pollTime = 5 * time.Second
)

// GetKubeConfig helps retrieve Kubernetes Config.
func GetKubeConfig(ctx context.Context) (*restclient.Config, error) {
	log := logger.GetLogger(ctx)
	var config *restclient.Config
	var err error
	// TODO-perf: can this be cached?
	kubecfgPath := getKubeConfigPath(ctx)
	if kubecfgPath != "" {
		log.Debugf("k8s client using kubeconfig from %s", kubecfgPath)
		config, err = clientcmd.BuildConfigFromFlags("", kubecfgPath)
		if err != nil {
			log.Errorf("BuildConfigFromFlags failed %v", err)
			return nil, err
		}
	} else {
		log.Debug("k8s client using in-cluster config")
		config, err = restclient.InClusterConfig()
		if err != nil {
			log.Errorf("InClusterConfig failed %v", err)
			return nil, err
		}
	}
	config.QPS, config.Burst = getClientThroughput(ctx, false)
	return config, nil
}

// getKubeConfigPath returns the Kubeconfig path from the environment variable KUBECONFIG.
// If the kubeconfig flag is supplied as an argument to the process, then it overrides the value
// obtained from the KUBECONFIG environment variable and uses the supplied flag value.
func getKubeConfigPath(ctx context.Context) string {
	log := logger.GetLogger(ctx)
	var kubecfgPath string
	// Check if the kubeconfig flag is set
	kubecfgFlag := flag.Lookup("kubeconfig")
	if kubecfgFlag != nil {
		flagValue := kubecfgFlag.Value.String()
		if flagValue != "" {
			kubecfgPath = flagValue
			log.Debugf("Kubeconfig path obtained from kubeconfig flag: %q", kubecfgPath)
		} else {
			log.Debug("Kubeconfig flag is set but empty, checking environment variable value")
		}
	} else {
		log.Debug("Kubeconfig flag not set, checking environment variable value")
	}
	if kubecfgPath == "" {
		// Get the Kubeconfig path from the environment variable
		kubecfgPath = os.Getenv(clientcmd.RecommendedConfigPathEnvVar)
		log.Debugf("Kubeconfig path obtained from environment variable %q: %q",
			clientcmd.RecommendedConfigPathEnvVar, kubecfgPath)
	}
	// Final logging of the Kubeconfig path used
	if kubecfgPath == "" {
		log.Debug("No Kubeconfig path found, either from environment variable or flag")
	} else {
		log.Debugf("Final Kubeconfig path used: %q", kubecfgPath)
	}
	return kubecfgPath
}

// NewClient creates a newk8s client based on a service account.
func NewClient(ctx context.Context) (clientset.Interface, error) {
	log := logger.GetLogger(ctx)
	config, err := GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("Failed to get KubeConfig. err: %v", err)
		return nil, err
	}
	return clientset.NewForConfig(config)
}

// NewSnapshotterClient creates a new external-snapshotter client based on a service account.
func NewSnapshotterClient(ctx context.Context) (snapshotterClientSet.Interface, error) {
	log := logger.GetLogger(ctx)
	config, err := GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("Failed to get KubeConfig. err: %v", err)
		return nil, err
	}
	return snapshotterClientSet.NewForConfig(config)
}

// GetRestClientConfigForSupervisor returns restclient config for given
// endpoint, port, certificate and token.
//
// The Supervisor token is short-lived and rotated in the pvcsi-provider-creds
// secret, so besides the initial BearerToken the config also sets
// BearerTokenFile. client-go then re-reads the file periodically, which lets
// every long-lived client, informer and reflector built from this config
// pick up rotated tokens without a pod restart.
func GetRestClientConfigForSupervisor(ctx context.Context, endpoint string, port string) *restclient.Config {
	return getRestClientConfigForSupervisor(ctx, endpoint, port,
		cnsconfig.DefaultpvCSIProviderPath+"/token", cnsconfig.DefaultpvCSIProviderPath+"/ca.crt")
}

func getRestClientConfigForSupervisor(ctx context.Context, endpoint, port, tokenFile,
	rootCAFile string) *restclient.Config {
	log := logger.GetLogger(ctx)
	token, err := os.ReadFile(tokenFile)
	if err != nil {
		return nil
	}
	if _, err := certutil.NewPool(rootCAFile); err != nil {
		log.Errorf("Expected to load root CA config from %s, but got err: %v", rootCAFile, err)
		return nil
	}
	config := &restclient.Config{
		Host: "https://" + net.JoinHostPort(endpoint, port),
		TLSClientConfig: restclient.TLSClientConfig{
			CAFile: rootCAFile,
		},
		BearerToken:     string(token),
		BearerTokenFile: tokenFile,
	}
	config.QPS, config.Burst = getClientThroughput(ctx, true)
	return config
}

// NewSupervisorClient creates a new supervisor client for given restClient config.
func NewSupervisorClient(ctx context.Context, config *restclient.Config) (clientset.Interface, error) {
	log := logger.GetLogger(ctx)
	log.Info("Connecting to supervisor cluster using the certs/token in Guest Cluster config")
	client, err := clientset.NewForConfig(config)
	if err != nil {
		log.Error("failed to connect to the supervisor cluster with err: %+v", err)
		return nil, err
	}

	return client, nil

}

// NewSupervisorSnapshotClient creates a new supervisor client for handling snapshot related objects
func NewSupervisorSnapshotClient(ctx context.Context, config *restclient.Config) (
	snapshotterClientSet.Interface, error) {
	log := logger.GetLogger(ctx)
	log.Info("Connecting to supervisor cluster using the certs/token in Guest Cluster " +
		"config to retrieve the snapshotter client")
	client, err := snapshotterClientSet.NewForConfig(config)
	if err != nil {
		log.Error("failed to connect to the supervisor cluster with err: %+v", err)
		return nil, err
	}
	return client, nil

}

// NewClientForGroup creates a new controller-runtime client for a new scheme.
// The input Group is added to this scheme.
func NewClientForGroup(ctx context.Context, config *restclient.Config, groupName string) (client.Client, error) {
	var err error
	log := logger.GetLogger(ctx)

	// Initialize controller-runtime logger to prevent log.SetLogger warning
	cr_log.SetLogger(zapr.NewLogger(log.Desugar()))

	scheme := runtime.NewScheme()
	switch groupName {
	case ccV1beta2.GroupVersion.Group:
		err = ccV1beta2.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add to scheme for %s with err: %+v", ccV1beta2.GroupVersion.Group, err)
			return nil, err
		}
	case wcpcapapis.GroupName:
		err = wcpcapapis.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add to scheme with err: %+v", err)
			return nil, err
		}
	case vmoperatortypes.GroupName:
		log.Info("adding scheme for vm-operator version v1alpha2")
		err = vmoperatortypes.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add to scheme with err: %+v", err)
			return nil, err
		}
		log.Info("adding scheme for vm-operator version v1alpha5")
		err = vmoperatorv1alpha5.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add to scheme with err: %+v", err)
			return nil, err
		}
	case cnsoperatorv1alpha1.GroupName:
		err = cnsoperatorv1alpha1.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add to scheme with err: %+v", err)
			return nil, err
		}
		err = migrationv1alpha1.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add to scheme with err: %+v", err)
			return nil, err
		}
		err = internalapis.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add to scheme with err: %+v", err)
			return nil, err
		}
		err = cnsvolumeoprequestv1alpha1.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add to scheme with err: %+v", err)
			return nil, err
		}
		err = csinodetopologyv1alpha1.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add CSINodeTopology to scheme with error: %+v", err)
			return nil, err
		}
		err = cnsvolumeinfov1alpha1.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add CNSVolumeInfo to scheme with error: %+v", err)
			return nil, err
		}

		err = storagepoolAPIs.AddToScheme(scheme)
		if err != nil {
			log.Errorf("failed to add StoragePool scheme with error :%+v", err)
			return nil, err
		}
	}

	c, err := client.New(config, client.Options{
		Scheme: scheme,
	})
	if err != nil {
		log.Errorf("failed to create client for group %s with err: %+v", groupName, err)
	}
	return c, err
}

// NewCnsFileAccessConfigWatcher creates a new ListWatch for VirtualMachines
// given rest client config.
func NewCnsFileAccessConfigWatcher(ctx context.Context, config *restclient.Config,
	namespace string) (*cache.ListWatch, error) {
	var err error
	log := logger.GetLogger(ctx)

	scheme := runtime.NewScheme()
	err = cnsoperatorv1alpha1.AddToScheme(scheme)
	if err != nil {
		log.Errorf("failed to add to scheme with err: %+v", err)
	}
	gvk := schema.GroupVersionKind{
		Group:   cnsoperatorv1alpha1.SchemeGroupVersion.Group,
		Version: cnsoperatorv1alpha1.SchemeGroupVersion.Version,
		Kind:    cnsfileaccessconfigKind,
	}

	httpClient, err := restclient.HTTPClientFor(config)
	if err != nil {
		log.Errorf("failed to create Http.Client with err: %+v", err)
		return nil, err
	}

	restClient, err := apiutils.RESTClientForGVK(gvk, false, false, config,
		serializer.NewCodecFactory(scheme), httpClient)
	if err != nil {
		log.Errorf("failed to create RESTClient with err: %+v", err)
		return nil, err
	}
	return cache.NewListWatchFromClient(restClient, cnsfileaccessconfigKind, namespace, fields.Everything()), nil
}

// NewVirtualMachineWatcher creates a new ListWatch for VirtualMachines given
// rest client config.
func NewVirtualMachineWatcher(ctx context.Context, config *restclient.Config,
	namespace string) (*cache.ListWatch, error) {
	var err error
	log := logger.GetLogger(ctx)

	scheme := runtime.NewScheme()
	log.Info("adding scheme for vm-operator version v1alpha2")
	err = vmoperatortypes.AddToScheme(scheme)
	if err != nil {
		log.Errorf("failed to add to scheme with err: %+v", err)
	}

	gvk := schema.GroupVersionKind{
		Group:   vmoperatortypes.GroupVersion.Group,
		Version: vmoperatortypes.GroupVersion.Version,
		Kind:    virtualMachineKind,
	}

	httpClient, err := restclient.HTTPClientFor(config)
	if err != nil {
		log.Errorf("failed to create Http.Client with err: %+v", err)
		return nil, err
	}

	restClient, err := apiutils.RESTClientForGVK(gvk, false, false, config,
		serializer.NewCodecFactory(scheme), httpClient)
	if err != nil {
		log.Errorf("failed to create RESTClient with err: %+v", err)
		return nil, err
	}
	return cache.NewListWatchFromClient(restClient, virtualMachineKind, namespace, fields.Everything()), nil
}

// NewCSINodeTopologyWatcher creates a new ListWatch for CSINodeTopology objects
// given rest client config.
func NewCSINodeTopologyWatcher(ctx context.Context, config *restclient.Config) (*cache.ListWatch, error) {
	var err error
	log := logger.GetLogger(ctx)

	scheme := runtime.NewScheme()
	err = csinodetopologyv1alpha1.AddToScheme(scheme)
	if err != nil {
		log.Errorf("failed to add to scheme with err: %+v", err)
		return nil, err
	}
	gvk := schema.GroupVersionKind{
		Group:   csinodetopologyv1alpha1.GroupName,
		Version: csinodetopologyv1alpha1.Version,
		Kind:    csiNodeTopologyKind,
	}

	httpClient, err := restclient.HTTPClientFor(config)
	if err != nil {
		log.Errorf("failed to create Http.Client with err: %+v", err)
		return nil, err
	}

	restClient, err := apiutils.RESTClientForGVK(gvk, false, false, config,
		serializer.NewCodecFactory(scheme), httpClient)
	if err != nil {
		log.Errorf("failed to create RESTClient for %s CR with err: %+v", csiNodeTopologyKind, err)
		return nil, err
	}
	return cache.NewListWatchFromClient(restClient, csiNodeTopologyKind, v1.NamespaceAll, fields.Everything()), nil
}

// CreateKubernetesClientFromConfig creaates a newk8s client from given
// kubeConfig file.
func CreateKubernetesClientFromConfig(kubeConfigPath string) (clientset.Interface, error) {

	cfg, err := clientcmd.BuildConfigFromFlags("", kubeConfigPath)
	if err != nil {
		return nil, err
	}

	client, err := clientset.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return client, nil
}

// GetNodeUUID returns node UUID set by CCM on the
// Kubernetes Node API object if is set to true.
// If not set, returns node UUID from K8s CSINode API
// object.
func GetNodeUUID(ctx context.Context,
	k8sclient clientset.Interface, nodeName string) (string, error) {
	log := logger.GetLogger(ctx)
	log.Infof("GetNodeUUID called for the node: %q", nodeName)
	node, err := k8sclient.StorageV1().CSINodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		log.Errorf("failed to get K8s CSINode with the name: %q. "+
			"Err: %v", nodeName, err)
		return "", err
	}
	nodeId := GetNodeIdFromCSINode(node)
	if nodeId == "" {
		log.Errorf("CSINode: %q with empty provider ID found. "+
			"Err: %v", nodeName, err)
		return "", err
	}
	log.Infof("Retrieved node UUID: %q for the CSINode: %q", nodeId, nodeName)
	return nodeId, nil
}

// getClientThroughput returns the QPS and Burst for the API server client.
// QPS and Burst default to 50.
// The maximum accepted value for QPS or Burst is set to 1000.
// The minimum accepted value for QPS or Burst is set to 5.
func getClientThroughput(ctx context.Context, isSupervisorClient bool) (float32, int) {
	log := logger.GetLogger(ctx)
	var envClientQPS, envClientBurst string
	qps := defaultClientQPS
	burst := defaultClientBurst

	if isSupervisorClient {
		envClientQPS = types.EnvSupervisorClientQPS
		envClientBurst = types.EnvSupervisorClientBurst
	} else {
		envClientQPS = types.EnvInClusterClientQPS
		envClientBurst = types.EnvInClusterClientBurst
	}

	if v := os.Getenv(envClientQPS); v != "" {
		value, err := strconv.ParseFloat(v, 32)
		if err != nil || float32(value) < minClientQPS || float32(value) > maxClientQPS {
			log.Warnf("Invalid value set for env variable %s: %v. Using default value.", envClientQPS, v)
		} else {
			qps = float32(value)
		}
	}
	if v := os.Getenv(envClientBurst); v != "" {
		if value, err := strconv.Atoi(v); err != nil || value < minClientBurst || value > maxClientBurst {
			log.Warnf("Invalid value set for env variable %s: %v. Using default value.", envClientBurst, v)
		} else {
			burst = value
		}
	}
	log.Debugf("Setting client QPS to %f and Burst to %d.", qps, burst)
	return qps, burst
}

// CreateCustomResourceDefinitionFromSpec creates the custom resource definition
// from given spec. If there is error, function will do the clean up.
func CreateCustomResourceDefinitionFromSpec(ctx context.Context, crdName string, crdSingular string, crdPlural string,
	crdKind string, crdGroup string, crdVersion string, crdScope apiextensionsv1.ResourceScope) error {
	crdSpec := &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name: crdName,
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: crdGroup,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    crdVersion,
					Served:  true,
					Storage: true,
				}},
			Scope: crdScope,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   crdPlural,
				Singular: crdSingular,
				Kind:     crdKind,
			},
		},
	}
	return createCustomResourceDefinition(ctx, crdSpec)
}

// CreateCustomResourceDefinitionFromManifest creates custom resource definition
// spec from manifest file.
func CreateCustomResourceDefinitionFromManifest(ctx context.Context, embedFiles embed.FS, fileName string) error {
	log := logger.GetLogger(ctx)
	manifestcrd, err := getCRDFromManifest(ctx, embedFiles, fileName)
	if err != nil {
		log.Errorf("Failed to read the CRD spec from manifest file: %s with err: %+v", fileName, err)
		return err
	}
	return createCustomResourceDefinition(ctx, manifestcrd)
}

// CreateOrUpdateCustomResourceDefinitionFromManifest creates the CRD in the manifest file, or updates
// the spec of the existing one, and waits until it is established. Unlike
// CreateCustomResourceDefinitionFromManifest, it never deletes the CRD, because deleting a CRD deletes
// all of its objects. A CRD that is not established in time is returned as an error for the caller
// to retry; calling it again is safe.
func CreateOrUpdateCustomResourceDefinitionFromManifest(ctx context.Context, embedFiles embed.FS,
	fileName string) error {
	log := logger.GetLogger(ctx)
	manifestcrd, err := getCRDFromManifest(ctx, embedFiles, fileName)
	if err != nil {
		log.Errorf("Failed to read the CRD spec from manifest file: %s with err: %+v", fileName, err)
		return err
	}
	cfg, err := GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("failed to get Kubernetes config. Err: %+v", err)
		return err
	}
	apiextensionsClientSet, err := apiextensionsclientset.NewForConfig(cfg)
	if err != nil {
		log.Errorf("failed to create Kubernetes client using config. Err: %+v", err)
		return err
	}
	return createOrUpdateCustomResourceDefinition(ctx, apiextensionsClientSet, manifestcrd, pollTime, timeout)
}

// createOrUpdateCustomResourceDefinition creates newCrd, or replaces the spec of the existing CRD
// with the spec of newCrd, and then polls every interval, for up to waitTimeout, until the CRD is
// established. It never deletes the CRD.
func createOrUpdateCustomResourceDefinition(ctx context.Context, clientSet apiextensionsclientset.Interface,
	newCrd *apiextensionsv1.CustomResourceDefinition, interval, waitTimeout time.Duration) error {
	log := logger.GetLogger(ctx)
	crdName := newCrd.Name
	crds := clientSet.ApiextensionsV1().CustomResourceDefinitions()
	crd, err := crds.Get(ctx, crdName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		log.Infof("Creating %q CRD", crdName)
		if _, err = crds.Create(ctx, newCrd, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("failed to create %q CRD: %w", crdName, err)
		}
		log.Infof("%q CRD created successfully", crdName)
	case err != nil:
		return fmt.Errorf("failed to read %q CRD: %w", crdName, err)
	default:
		log.Infof("Updating %q CRD (resourceVersion %q)", crdName, crd.ResourceVersion)
		crd.Spec = newCrd.Spec
		if _, err = crds.Update(ctx, crd, metav1.UpdateOptions{}); err != nil {
			return fmt.Errorf("failed to update %q CRD: %w", crdName, err)
		}
		log.Infof("%q CRD updated successfully", crdName)
	}
	err = wait.PollUntilContextTimeout(ctx, interval, waitTimeout, true, func(ctx context.Context) (bool, error) {
		crd, err := crds.Get(ctx, crdName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		for _, cond := range crd.Status.Conditions {
			if cond.Type == apiextensionsv1.Established && cond.Status == apiextensionsv1.ConditionTrue {
				return true, nil
			}
		}
		log.Infof("Waiting for %q CRD to be established", crdName)
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("%q CRD is not established: %w", crdName, err)
	}
	log.Infof("%q CRD is established", crdName)
	return nil
}

// GetNodeIdFromCSINode gets the UUID from CSINode object
func GetNodeIdFromCSINode(csiNode *storagev1.CSINode) string {
	drivers := csiNode.Spec.Drivers
	for _, driver := range drivers {
		if driver.Name == types.Name {
			return driver.NodeID
		}
	}
	return ""
}

// createCustomResourceDefinition takes a custom resource definition spec and
// creates it on the API server.
func createCustomResourceDefinition(ctx context.Context, newCrd *apiextensionsv1.CustomResourceDefinition) error {
	log := logger.GetLogger(ctx)
	// Get a config to talk to the apiserver.
	cfg, err := GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("failed to get Kubernetes config. Err: %+v", err)
		return err
	}
	apiextensionsClientSet, err := apiextensionsclientset.NewForConfig(cfg)
	if err != nil {
		log.Errorf("failed to create Kubernetes client using config. Err: %+v", err)
		return err
	}

	crdName := newCrd.ObjectMeta.Name
	crd, err := apiextensionsClientSet.ApiextensionsV1().CustomResourceDefinitions().Get(ctx,
		crdName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = apiextensionsClientSet.ApiextensionsV1().CustomResourceDefinitions().Create(ctx,
			newCrd, metav1.CreateOptions{})
		if err != nil {
			log.Errorf("Failed to create %q CRD with err: %+v", crdName, err)
			return err
		}
		log.Infof("%q CRD created successfully", crdName)
	} else {
		// Update the existing CRD with new CRD.
		crd.Spec = newCrd.Spec
		crd.Status = newCrd.Status
		_, err = apiextensionsClientSet.ApiextensionsV1().CustomResourceDefinitions().Update(ctx,
			crd, metav1.UpdateOptions{})
		if err != nil {
			log.Errorf("Failed to update %q CRD with err: %+v", crdName, err)
			return err
		}
		log.Infof("%q CRD updated successfully", crdName)
		return nil
	}

	err = waitForCustomResourceToBeEstablished(ctx, apiextensionsClientSet, crdName)
	if err != nil {
		log.Errorf("CRD %q created but failed to establish. Err: %+v", crdName, err)
	}
	return err
}

// waitForCustomResourceToBeEstablished waits until the CRD status is Established.
func waitForCustomResourceToBeEstablished(ctx context.Context,
	clientSet apiextensionsclientset.Interface, crdName string) error {
	log := logger.GetLogger(ctx)
	err := wait.PollUntilContextTimeout(ctx, pollTime, timeout, true,
		func(ctx context.Context) (bool, error) {
			crd, err := clientSet.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, crdName, metav1.GetOptions{})
			if err != nil {
				log.Errorf("Failed to get %q CRD with err: %+v", crdName, err)
				return false, err
			}
			for _, cond := range crd.Status.Conditions {
				switch cond.Type {
				case apiextensionsv1.Established:
					if cond.Status == apiextensionsv1.ConditionTrue {
						return true, err
					}
				case apiextensionsv1.NamesAccepted:
					if cond.Status == apiextensionsv1.ConditionFalse {
						log.Debugf("Name conflict while waiting for %q CRD creation", cond.Reason)
					}
				}
			}
			return false, err
		})

	// If there is an error, delete the object to keep it clean.
	if err != nil {
		log.Infof("Cleanup %q CRD because the CRD created was not successfully established. Err: %+v", crdName, err)
		deleteErr := clientSet.ApiextensionsV1().CustomResourceDefinitions().Delete(ctx,
			crdName, *metav1.NewDeleteOptions(0))
		if deleteErr != nil {
			log.Errorf("Failed to delete %q CRD with err: %+v", crdName, deleteErr)
		}
	}
	return err
}

// getCRDFromManifest reads a .json/yaml file and returns the CRD in it.
func getCRDFromManifest(ctx context.Context, embedFS embed.FS, fileName string) (
	*apiextensionsv1.CustomResourceDefinition, error) {
	var crd apiextensionsv1.CustomResourceDefinition
	log := logger.GetLogger(ctx)
	data, err := embedFS.ReadFile(fileName)
	if err != nil {
		log.Errorf("Failed to read the manifest file: %s. Error: %+v", fileName, err)
		return nil, err
	}
	json, err := utilyaml.ToJSON(data)
	if err != nil {
		log.Errorf("Failed to convert the manifest file: %s content to JSON with error: %+v", fileName, err)
		return nil, err
	}

	if err := runtime.DecodeInto(legacyscheme.Codecs.UniversalDecoder(), json, &crd); err != nil {
		log.Errorf("Failed to decode json content: %+v to crd with error: %+v", json, err)
		return nil, err
	}
	return &crd, nil
}

// PatchFinalizers updates only the finalizers of the object without modifying other fields
// or incrementing the resource version.
func PatchFinalizers(ctx context.Context, c client.Client, obj client.Object, finalizers []string) error {
	original := obj.DeepCopyObject().(client.Object)
	obj.SetFinalizers(finalizers)
	patch := client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})
	return c.Patch(ctx, obj, patch)
}

// PVCAnnotationPatch lists the annotation keys to set and to remove on a PVC.
// Annotation keys that are not listed are left untouched. A key must not appear
// in both Set and Remove.
type PVCAnnotationPatch struct {
	// Set maps annotation keys to the values to write.
	Set map[string]string
	// Remove lists annotation keys to delete.
	Remove []string
}

// IsEmpty returns true when the patch neither sets nor removes any key.
func (p PVCAnnotationPatch) IsEmpty() bool {
	return len(p.Set) == 0 && len(p.Remove) == 0
}

// errCheckFailed ends the conflict retry when the check callback fails.
var errCheckFailed = errors.New("annotation check failed")

// PVCAnnotationCheck inspects a PVC that was just read from the API server and
// returns the annotation change to make. An empty patch means the PVC is
// already in the desired state and nothing is written. A returned error aborts
// the operation without retrying.
type PVCAnnotationCheck func(ctx context.Context, pvc *v1.PersistentVolumeClaim) (PVCAnnotationPatch, error)

// buildPVCAnnotationMergePatch builds a JSON merge patch that touches only the
// keys in the given patch. When resourceVersion is not empty it is included, so
// the API server rejects the patch with a conflict if the PVC has changed since
// it was read.
func buildPVCAnnotationMergePatch(patch PVCAnnotationPatch, resourceVersion string) ([]byte, error) {
	annotations := make(map[string]interface{}, len(patch.Set)+len(patch.Remove))
	for k, v := range patch.Set {
		annotations[k] = v
	}
	for _, k := range patch.Remove {
		if _, ok := patch.Set[k]; ok {
			return nil, fmt.Errorf("annotation key %q is in both the set and remove lists", k)
		}
		annotations[k] = nil
	}
	metadata := map[string]interface{}{"annotations": annotations}
	if resourceVersion != "" {
		metadata["resourceVersion"] = resourceVersion
	}
	return json.Marshal(map[string]interface{}{"metadata": metadata})
}

// PatchPVCAnnotations sets and removes only the annotation keys listed in patch
// on the given PVC, using a merge patch without a resourceVersion precondition.
// Other annotations are never sent, so a key removed by another writer is not
// brought back. It is idempotent: setting an existing value or removing a
// missing key succeeds.
func PatchPVCAnnotations(ctx context.Context, k8sClient clientset.Interface,
	namespace, name string, patch PVCAnnotationPatch) error {
	log := logger.GetLogger(ctx)

	if patch.IsEmpty() {
		log.Infof("No annotation changes requested for PVC %s/%s, nothing to patch", namespace, name)
		return nil
	}
	patchBytes, err := buildPVCAnnotationMergePatch(patch, "")
	if err != nil {
		return logger.LogNewErrorf(log, "failed to build annotation patch for PVC %s/%s: %v", namespace, name, err)
	}
	log.Infof("Patching PVC %s/%s annotations: set keys %v, remove keys %v",
		namespace, name, annotationKeys(patch.Set), patch.Remove)
	_, err = k8sClient.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, name,
		apitypes.MergePatchType, patchBytes, metav1.PatchOptions{})
	if err != nil {
		log.Errorf("Failed to patch annotations on PVC %s/%s: %v", namespace, name, err)
		return fmt.Errorf("failed to patch PVC %s/%s: %w", namespace, name, err)
	}
	return nil
}

// ConditionallyPatchPVCAnnotations reads the PVC from the API server, runs check
// on it, and applies the returned patch conditional on the resourceVersion that
// was read. On a 409 conflict it reads the PVC again and runs check again, a
// bounded number of times (retry.DefaultRetry). If the conflicts persist, the
// returned error wraps the conflict error, so callers can test it with
// apierrors.IsConflict and requeue. Errors from the read or from check are
// returned without retrying. When check returns an empty patch, nothing is
// written and the PVC that was read is returned.
func ConditionallyPatchPVCAnnotations(ctx context.Context, k8sClient clientset.Interface,
	namespace, name string, check PVCAnnotationCheck) (*v1.PersistentVolumeClaim, error) {
	log := logger.GetLogger(ctx)

	var result *v1.PersistentVolumeClaim
	var checkErr error
	attempt := 0
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		attempt++
		pvc, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		patch, err := check(ctx, pvc)
		if err != nil {
			// Stop the retry even if check returned a conflict error.
			checkErr = err
			return errCheckFailed
		}
		if patch.IsEmpty() {
			log.Infof("PVC %s/%s is already in the desired annotation state, nothing to patch", namespace, name)
			result = pvc
			return nil
		}
		patchBytes, err := buildPVCAnnotationMergePatch(patch, pvc.ResourceVersion)
		if err != nil {
			return err
		}
		log.Infof("Conditionally patching PVC %s/%s (attempt %d, resourceVersion %s): set keys %v, remove keys %v",
			namespace, name, attempt, pvc.ResourceVersion, annotationKeys(patch.Set), patch.Remove)
		result, err = k8sClient.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, name,
			apitypes.MergePatchType, patchBytes, metav1.PatchOptions{})
		if apierrors.IsConflict(err) {
			log.Warnf("Conflict while patching PVC %s/%s at resourceVersion %s, will re-read and retry",
				namespace, name, pvc.ResourceVersion)
		}
		return err
	})
	if checkErr != nil {
		return nil, checkErr
	}
	if err != nil {
		log.Errorf("Failed to conditionally patch annotations on PVC %s/%s after %d attempt(s): %v",
			namespace, name, attempt, err)
		return nil, fmt.Errorf("failed to conditionally patch PVC %s/%s: %w", namespace, name, err)
	}
	return result, nil
}

// PVCMetadataPatch lists the annotation and finalizer changes to make on a PVC in a single patch.
// Annotation keys and finalizers that are not listed are left untouched. A finalizer must not appear
// in both AddFinalizers and RemoveFinalizers.
type PVCMetadataPatch struct {
	// Annotations lists the annotation keys to set and to remove.
	Annotations PVCAnnotationPatch
	// AddFinalizers lists the finalizers to add. A finalizer that is already present is not added again.
	AddFinalizers []string
	// RemoveFinalizers lists the finalizers to remove. A finalizer that is not present is ignored.
	RemoveFinalizers []string
}

// IsEmpty returns true when the patch changes neither annotations nor finalizers.
func (p PVCMetadataPatch) IsEmpty() bool {
	return p.Annotations.IsEmpty() && len(p.AddFinalizers) == 0 && len(p.RemoveFinalizers) == 0
}

// PVCMetadataCheck inspects a PVC that was just read from the API server and returns the
// annotation and finalizer changes to make. An empty patch means the PVC is already in the desired
// state and nothing is written. A returned error aborts the operation without retrying.
type PVCMetadataCheck func(ctx context.Context, pvc *v1.PersistentVolumeClaim) (PVCMetadataPatch, error)

// buildPVCMetadataMergePatch builds a JSON merge patch for patch, applied to pvc as it was read. A
// merge patch replaces the finalizer list as a whole, so the new list is computed from pvc's
// finalizers. That is only safe because the patch always carries pvc's resourceVersion, so the API
// server rejects it if the PVC changed in between. It returns nil when the patch would change
// nothing.
func buildPVCMetadataMergePatch(pvc *v1.PersistentVolumeClaim, patch PVCMetadataPatch) ([]byte, error) {
	for _, f := range patch.AddFinalizers {
		if slices.Contains(patch.RemoveFinalizers, f) {
			return nil, fmt.Errorf("finalizer %q is in both the add and remove lists", f)
		}
	}
	metadata := map[string]interface{}{"resourceVersion": pvc.ResourceVersion}
	if !patch.Annotations.IsEmpty() {
		annotations := make(map[string]interface{}, len(patch.Annotations.Set)+len(patch.Annotations.Remove))
		for k, v := range patch.Annotations.Set {
			annotations[k] = v
		}
		for _, k := range patch.Annotations.Remove {
			if _, ok := patch.Annotations.Set[k]; ok {
				return nil, fmt.Errorf("annotation key %q is in both the set and remove lists", k)
			}
			annotations[k] = nil
		}
		metadata["annotations"] = annotations
	}
	finalizers := slices.DeleteFunc(slices.Clone(pvc.Finalizers), func(f string) bool {
		return slices.Contains(patch.RemoveFinalizers, f)
	})
	for _, f := range patch.AddFinalizers {
		if !slices.Contains(finalizers, f) {
			finalizers = append(finalizers, f)
		}
	}
	if !slices.Equal(finalizers, pvc.Finalizers) {
		// An empty list (not null) removes every finalizer in a merge patch.
		if finalizers == nil {
			finalizers = []string{}
		}
		metadata["finalizers"] = finalizers
	}
	if len(metadata) == 1 {
		return nil, nil
	}
	return json.Marshal(map[string]interface{}{"metadata": metadata})
}

// ConditionallyPatchPVCMetadata is ConditionallyPatchPVCAnnotations for a patch that can also add
// and remove finalizers, so that annotations and finalizers change together or not at all. It reads
// the PVC from the API server, runs check on it, and applies the returned patch conditional on the
// resourceVersion that was read. On a 409 conflict it reads the PVC again and runs check again, a
// bounded number of times (retry.DefaultRetry). If the conflicts persist, the returned error wraps
// the conflict error, so callers can test it with apierrors.IsConflict and requeue. Errors from the
// read or from check are returned without retrying. When check returns a patch that changes nothing,
// nothing is written and the PVC that was read is returned.
func ConditionallyPatchPVCMetadata(ctx context.Context, k8sClient clientset.Interface,
	namespace, name string, check PVCMetadataCheck) (*v1.PersistentVolumeClaim, error) {
	log := logger.GetLogger(ctx)

	var result *v1.PersistentVolumeClaim
	var checkErr error
	attempt := 0
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		attempt++
		pvc, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		patch, err := check(ctx, pvc)
		if err != nil {
			// Stop the retry even if check returned a conflict error.
			checkErr = err
			return errCheckFailed
		}
		patchBytes, err := buildPVCMetadataMergePatch(pvc, patch)
		if err != nil {
			return err
		}
		if patchBytes == nil {
			log.Infof("PVC %s/%s is already in the desired annotation and finalizer state, nothing to patch",
				namespace, name)
			result = pvc
			return nil
		}
		log.Infof("Conditionally patching PVC %s/%s (attempt %d, resourceVersion %s): set keys %v, "+
			"remove keys %v, add finalizers %v, remove finalizers %v", namespace, name, attempt,
			pvc.ResourceVersion, annotationKeys(patch.Annotations.Set), patch.Annotations.Remove,
			patch.AddFinalizers, patch.RemoveFinalizers)
		result, err = k8sClient.CoreV1().PersistentVolumeClaims(namespace).Patch(ctx, name,
			apitypes.MergePatchType, patchBytes, metav1.PatchOptions{})
		if apierrors.IsConflict(err) {
			log.Warnf("Conflict while patching PVC %s/%s at resourceVersion %s, will re-read and retry",
				namespace, name, pvc.ResourceVersion)
		}
		return err
	})
	if checkErr != nil {
		return nil, checkErr
	}
	if err != nil {
		log.Errorf("Failed to conditionally patch PVC %s/%s after %d attempt(s): %v",
			namespace, name, attempt, err)
		return nil, fmt.Errorf("failed to conditionally patch PVC %s/%s: %w", namespace, name, err)
	}
	return result, nil
}

// annotationKeys returns the keys of m, for logging.
func annotationKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// RetainPersistentVolume updates the PersistentVolume's ReclaimPolicy to Retain.
// This is useful to preserve the PersistentVolume even if the associated PersistentVolumeClaim is deleted.
func RetainPersistentVolume(ctx context.Context, k8sClient clientset.Interface, pvName string) error {
	log := logger.GetLogger(ctx).With("name", pvName)

	if pvName == "" {
		return logger.LogNewError(log, "PV name is empty")
	}

	// Merge patch: sets only the reclaim policy, no update conflicts.
	patch, err := json.Marshal(map[string]any{
		"spec": map[string]any{"persistentVolumeReclaimPolicy": v1.PersistentVolumeReclaimRetain},
	})
	if err != nil {
		return err
	}
	_, err = k8sClient.CoreV1().PersistentVolumes().Patch(ctx, pvName, apitypes.MergePatchType, patch,
		metav1.PatchOptions{})
	if err != nil {
		log.Errorf("Failed to set the reclaim policy to retain. Error: %s", err.Error())
		return err
	}

	log.Info("Successfully retained PV")
	return nil
}

// DeletePersistentVolumeClaim deletes the PersistentVolumeClaim with the given name and namespace.
func DeletePersistentVolumeClaim(ctx context.Context, k8sClient clientset.Interface,
	pvcName, pvcNamespace string) error {
	log := logger.GetLogger(ctx).With("name", fmt.Sprintf("%s/%s", pvcNamespace, pvcName))

	if pvcName == "" {
		return logger.LogNewErrorf(log, "PVC name is empty")
	}

	err := k8sClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Delete(ctx, pvcName, metav1.DeleteOptions{})
	if err != nil {
		log.Errorf("Failed to delete PVC. Error: %s", err.Error())
		return err
	}

	log.Info("Successfully deleted PVC")
	return nil
}

// DeletePersistentVolume deletes the PersistentVolume with the given name.
func DeletePersistentVolume(ctx context.Context, k8sClient clientset.Interface, pvName string) error {
	log := logger.GetLogger(ctx).With("name", pvName)

	if pvName == "" {
		return logger.LogNewErrorf(log, "PV name is empty")
	}

	err := k8sClient.CoreV1().PersistentVolumes().Delete(ctx, pvName, metav1.DeleteOptions{})
	if err != nil {
		log.Errorf("Failed to delete PV. Error: %s", err.Error())
		return err
	}

	log.Info("Successfully deleted PV")
	return nil
}

// GetPersistentVolume gets the PersistentVolume with the given name.
// Returns the PV if found, or nil with no error if not found.
func GetPersistentVolume(
	ctx context.Context, k8sClient clientset.Interface,
	pvName string,
) (*v1.PersistentVolume, error) {
	log := logger.GetLogger(ctx).With("name", pvName)

	if pvName == "" {
		return nil, logger.LogNewErrorf(log, "PV name is empty")
	}

	pv, err := k8sClient.CoreV1().PersistentVolumes().Get(ctx, pvName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			log.Debug("PV not found")
			return nil, nil
		}
		log.Errorf("Failed to get PV. Error: %s", err.Error())
		return nil, err
	}

	log.Debug("Successfully retrieved PV")
	return pv, nil
}

// ListPersistentVolumes lists PersistentVolumes with the given list options.
// Returns empty list with no error if no PVs are found.
func ListPersistentVolumes(
	ctx context.Context, k8sClient clientset.Interface,
	listOptions metav1.ListOptions) (*v1.PersistentVolumeList, error) {
	log := logger.GetLogger(ctx)

	pvList, err := k8sClient.CoreV1().PersistentVolumes().List(ctx, listOptions)
	if err != nil {
		log.With("labelSelector", listOptions.LabelSelector).Errorf("Failed to list PVs. Error: %s", err.Error())
		return nil, err
	}

	log.With("labelSelector", listOptions.LabelSelector).With("count", len(pvList.Items)).Debug("Successfully listed PVs")
	return pvList, nil
}

// UpdateStatus updates the status subresource of the given Kubernetes object.
// If the object is a Custom Resource, make sure that the `subresources` field in the
// CustomResourceDefinition includes `status` to enable status subresource updates.
func UpdateStatus(ctx context.Context, c client.Client, obj client.Object) error {
	log := logger.GetLogger(ctx).
		With("kind", obj.GetObjectKind().GroupVersionKind().Kind).
		With("name", obj.GetNamespace()+"/"+obj.GetName())
	if err := c.Status().Update(ctx, obj); err != nil {
		log.Errorf("Failed to update status. err: %v", err)
		return err
	}

	log.Debug("Successfully updated status.")
	return nil
}

// AddFinalizerOnPVC adds the specified finalizer to the PersistentVolumeClaim (PVC)
// if it is not already present.
func AddFinalizerOnPVC(ctx context.Context, k8sClient clientset.Interface, pvcName, pvcNamespace,
	finalizer string) error {
	log := logger.GetLogger(ctx).
		With("name", fmt.Sprintf("%s/%s", pvcNamespace, pvcName), "finalizer", finalizer)

	if pvcName == "" {
		return logger.LogNewErrorf(log, "PVC name is empty")
	}

	// Strategic merge patch: appends only the below finalizer, no update conflicts.
	patch, err := finalizerPatch("finalizers", finalizer)
	if err != nil {
		return err
	}

	_, err = k8sClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Patch(ctx, pvcName,
		apitypes.StrategicMergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		// The API server rejects (Forbidden) a new finalizer on a PVC that is being
		// deleted. There is nothing left to protect, so carry on.
		// Forbidden also covers RBAC denials, so confirm the PVC is being deleted.
		if apierrors.IsForbidden(err) {
			if pvc, getErr := k8sClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Get(ctx, pvcName,
				metav1.GetOptions{}); getErr == nil && pvc.DeletionTimestamp != nil {
				log.Info("PVC is being deleted. Skipping adding finalizer.")
				return nil
			}
		}
		log.Errorf("Failed to add finalizer on PVC. Error: %s", err.Error())
		return err
	}

	log.Info("Successfully added finalizer on PVC")
	return nil
}

// RemoveFinalizerFromPVC removes the specified finalizer from the PersistentVolumeClaim (PVC)
// if it is present.
func RemoveFinalizerFromPVC(ctx context.Context, k8sClient clientset.Interface, pvcName, pvcNamespace,
	finalizer string) error {
	log := logger.GetLogger(ctx).
		With("name", fmt.Sprintf("%s/%s", pvcNamespace, pvcName), "finalizer", finalizer)

	if pvcName == "" {
		return logger.LogNewErrorf(log, "PVC name is empty")
	}

	// Strategic merge patch: removes only this finalizer, no update conflicts.
	patch, err := finalizerPatch("$deleteFromPrimitiveList/finalizers", finalizer)
	if err != nil {
		return err
	}

	_, err = k8sClient.CoreV1().PersistentVolumeClaims(pvcNamespace).Patch(ctx, pvcName,
		apitypes.StrategicMergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		log.Errorf("Failed to remove finalizer from PVC. Error: %s", err.Error())
		return err
	}

	log.Info("Successfully removed finalizer from PVC")
	return nil
}

// AddFinalizer adds the specified finalizer to the given Kubernetes object if it is not already present.
// It updates the object in the Kubernetes cluster to persist the change.
func AddFinalizer(ctx context.Context, c client.Client, obj client.Object, finalizer string) error {
	log := logger.GetLogger(ctx).
		With("finalizer", finalizer).
		With("kind", obj.GetObjectKind().GroupVersionKind().Kind).
		With("name", obj.GetNamespace()+"/"+obj.GetName())

	if !controllerutil.AddFinalizer(obj, finalizer) {
		log.Info("Finalizer already present. No update needed.")
		return nil
	}

	log.Info("Adding finalizer to object.")
	return c.Update(ctx, obj)
}

// RemoveFinalizer removes the specified finalizer from the given Kubernetes object if it is present.
// It updates the object in the Kubernetes cluster to persist the change.
func RemoveFinalizer(ctx context.Context, c client.Client, obj client.Object, finalizer string) error {
	log := logger.GetLogger(ctx).
		With("finalizer", finalizer).
		With("kind", obj.GetObjectKind().GroupVersionKind().Kind).
		With("name", obj.GetNamespace()+"/"+obj.GetName())

	if !controllerutil.RemoveFinalizer(obj, finalizer) {
		log.Info("Finalizer not present. No update needed.")
		return nil
	}

	log.Info("Removing finalizer from object.")
	return c.Update(ctx, obj)
}

// PatchObject patches a Kubernetes object using strategic merge patch.
// This function creates a patch between the original and modified objects and applies it using the client.
// It returns an error if the patch operation fails.
func PatchObject(ctx context.Context, k8sClient client.Client, original, modified client.Object) error {
	log := logger.GetLogger(ctx)

	// Marshal the original object
	oldData, err := json.Marshal(original)
	if err != nil {
		log.Errorf("PatchObject: Failed to marshal original object %s/%s: %v",
			original.GetNamespace(), original.GetName(), err)
		return err
	}

	// Marshal the modified object
	newData, err := json.Marshal(modified)
	if err != nil {
		log.Errorf("PatchObject: Failed to marshal modified object %s/%s: %v",
			modified.GetNamespace(), modified.GetName(), err)
		return err
	}

	// Create merge patch (compatible with both native K8s resources and CRDs)
	patchBytes, err := jsonpatch.CreateMergePatch(oldData, newData)
	if err != nil {
		log.Errorf("PatchObject: Error creating merge patch for object %s/%s: %v",
			original.GetNamespace(), original.GetName(), err)
		return err
	}

	// Apply the patch
	patch := client.RawPatch(apitypes.MergePatchType, patchBytes)
	if err := k8sClient.Patch(ctx, original, patch); err != nil {
		log.Errorf("PatchObject: Failed to patch object %s/%s: %v",
			original.GetNamespace(), original.GetName(), err)
		return err
	}

	log.Debugf("PatchObject: Successfully patched object %s/%s",
		original.GetNamespace(), original.GetName())
	return nil
}

// GetPreferredVersionForCRD uses the discovery API to find the preferred version
// of a CRD as declared by the API server.
// Safe for well-behaved CRDs (e.g., VSphereCluster) where all served versions
// expose the same resources
func GetPreferredVersionForCRD(
	ctx context.Context, cfg *restclient.Config, group, resource string) (string, error) {
	log := logger.GetLogger(ctx)
	log.Infof("Looking up preferred version for group=%q resource=%q", group, resource)

	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		log.Errorf("Failed to create discovery client: %+v", err)
		return "", err
	}
	return getPreferredVersionFromDiscovery(ctx, dc, group, resource)
}

// getPreferredVersionFromDiscovery contains the version-resolution logic and is
// separated from GetPreferredVersionForCRD to allow unit testing via a mock discovery client.
func getPreferredVersionFromDiscovery(
	ctx context.Context, dc discovery.DiscoveryInterface, group, resource string) (string, error) {
	log := logger.GetLogger(ctx)

	groups, lists, err := dc.ServerGroupsAndResources()
	if err != nil {
		if lists == nil {
			log.Errorf("Discovery returned no data (lists=nil): %+v", err)
			return "", err
		}
		log.Warnf("Partial discovery error (continuing with available data): %+v", err)
		// If the target group specifically failed discovery, surface that error now
		// rather than returning a misleading "not found" at the end.
		if failedGroups, ok := discovery.GroupDiscoveryFailedErrorGroups(err); ok {
			for gv, groupErr := range failedGroups {
				if gv.Group == group {
					return "", fmt.Errorf("discovery failed for group %q: %w", group, groupErr)
				}
			}
		}
	}

	log.Debugf("Scanning %d API groups for preferred version of group=%q", len(groups), group)
	for _, g := range groups {
		if g.Name == group && g.PreferredVersion.Version != "" {
			log.Debugf("Found preferredVersion=%q for group=%q", g.PreferredVersion.Version, group)
			return g.PreferredVersion.Version, nil
		}
	}

	// Fallback: group not found in groups list — scan lists for any version serving the resource.
	log.Debugf("Group=%q not in preferred-version list, scanning %d resource lists as fallback",
		group, len(lists))
	for _, list := range lists {
		gv, parseErr := schema.ParseGroupVersion(list.GroupVersion)
		if parseErr != nil {
			log.Warnf("Skipping unparseable GroupVersion=%q: %+v", list.GroupVersion, parseErr)
			continue
		}
		if gv.Group != group {
			continue
		}
		for _, r := range list.APIResources {
			if r.Name == resource {
				log.Debugf("Found resource=%q in version=%q via fallback scan", resource, gv.Version)
				return gv.Version, nil
			}
		}
	}

	return "", fmt.Errorf("group %q resource %q not found in discovery", group, resource)
}

// finalizerPatch builds a strategic merge patch for one finalizer. key is
// "finalizers" to add or "$deleteFromPrimitiveList/finalizers" to remove.
func finalizerPatch(key, finalizer string) ([]byte, error) {
	return json.Marshal(map[string]any{
		"metadata": map[string]any{key: []string{finalizer}},
	})
}
