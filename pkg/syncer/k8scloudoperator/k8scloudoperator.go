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

package k8scloudoperator

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/davecgh/go-spew/spew"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/util/wait"
	clientset "k8s.io/client-go/kubernetes"
	api "k8s.io/kubernetes/pkg/apis/core"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/certwatcher"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/tlsprofile"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"

	csitypes "sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/types"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	vmUUIDLabel                 = "vmware-system-vm-uuid"
	defaultPodPollIntervalInSec = 2
	spTypePrefix                = "cns.vmware.com/"
	spTypeAnnotationKey         = spTypePrefix + "StoragePoolTypeHint"
	// PVC annotation key to specify the node to which PV should be affinitized.
	nodeAffinityAnnotationKey = "failure-domain.beta.vmware.com/node"
	vsanDirectType            = spTypePrefix + "vsanD"
	vsanSnaType               = spTypePrefix + "vsan-sna"
	spTypeLabelKey            = spTypePrefix + "StoragePoolType"
	diskDecommissionModeField = "decommMode"

	// DefaultK8sCloudOperatorCertDir is the directory containing the mTLS
	// identity (tls.crt, tls.key) this gRPC server presents, and the CA
	// bundle (ca.crt) used to authenticate calling clients.
	DefaultK8sCloudOperatorCertDir = "/etc/vmware/wcp/k8s-cloud-operator-certs"

	// k8sCloudOperatorClientCertCN is the expected CommonName on the client
	// certificate presented by callers of this service. Only holders of a
	// certificate issued for this identity are authorized to invoke any RPC,
	// even though the CA also signs this server's own certificate.
	k8sCloudOperatorClientCertCN = "vmware-system-csi-k8scloudoperator-client"

	// K8sCloudOperatorCACertName is the cert-manager Certificate name of the
	// K8sCloudOperator root CA. It signs both K8sCloudOperatorServerCertName
	// and K8sCloudOperatorClientCertName below.
	K8sCloudOperatorCACertName = "vmware-system-csi-k8scloudoperator-ca-cert"

	// K8sCloudOperatorServerCertName and K8sCloudOperatorClientCertName are
	// the two leaves signed by K8sCloudOperatorCACertName.
	K8sCloudOperatorServerCertName = "vmware-system-csi-k8scloudoperator-server-cert"
	K8sCloudOperatorClientCertName = "vmware-system-csi-k8scloudoperator-client-cert"
)

type k8sCloudOperator struct {
	k8sClient clientset.Interface
}

// initK8sCloudOperatorType initializes the k8sCloudOperator struct.
func initK8sCloudOperatorType(ctx context.Context) (*k8sCloudOperator, error) {
	var err error
	k8sCloudOperator := k8sCloudOperator{}
	log := logger.GetLogger(ctx)

	// Create the kubernetes client from config.
	k8sCloudOperator.k8sClient, err = k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("Creating Kubernetes client failed. Err: %v", err)
		return nil, err
	}
	return &k8sCloudOperator, nil
}

// InitK8sCloudOperatorService initializes the K8s Cloud Operator Service.
func InitK8sCloudOperatorService(ctx context.Context) error {
	log := logger.GetLogger(ctx)
	log.Infof("Trying to initialize the K8s Cloud Operator gRPC service")
	k8sCloudOperatorServicePort := common.GetK8sCloudOperatorServicePort(ctx)
	log.Debugf("K8s Cloud Operator Service will be running on port %d", k8sCloudOperatorServicePort)
	port := flag.Int("port", k8sCloudOperatorServicePort, "The k8s cloud operator service port")
	lis, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		log.Errorf("failed to listen. Err: %v", err)
		return err
	}
	serverCreds, err := newServerTransportCredentials(ctx)
	if err != nil {
		log.Errorf("failed to set up TLS credentials for K8s Cloud Operator gRPC service. Err: %v", err)
		return err
	}
	grpcServer := grpc.NewServer(grpc.Creds(serverCreds))
	server, err := initK8sCloudOperatorType(ctx)
	if err != nil {
		return err
	}
	RegisterK8SCloudOperatorServer(grpcServer, server)
	err = grpcServer.Serve(lis)
	if err != nil {
		log.Errorf("Failed to accept incoming connections on k8s Cloud Operator gRPC server. Err: %+v", err)
		return err
	}
	log.Infof("Successfully initialized the K8s Cloud Operator gRPC service")
	return nil
}

// newServerTransportCredentials builds the mTLS server credentials for the
// K8s Cloud Operator gRPC service. It requires and verifies a client
// certificate on every connection, and additionally pins the accepted client
// identity to k8sCloudOperatorClientCertCN so that only that specific
// identity - not any certificate merely signed by the same CA - may call any
// RPC on this service.
func newServerTransportCredentials(ctx context.Context) (credentials.TransportCredentials, error) {
	return newServerTransportCredentialsFromDir(ctx, DefaultK8sCloudOperatorCertDir)
}

// newServerTransportCredentialsFromDir is newServerTransportCredentials with the directory holding
// tls.crt, tls.key and ca.crt made explicit so that tests can point it at generated certificates.
func newServerTransportCredentialsFromDir(ctx context.Context, certDir string) (credentials.TransportCredentials,
	error) {
	log := logger.GetLogger(ctx)
	certPath := certDir + "/tls.crt"
	keyPath := certDir + "/tls.key"
	caPath := certDir + "/ca.crt"

	cw, err := certwatcher.New(certPath, keyPath, caPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load K8s Cloud Operator server certificate: %w", err)
	}
	go func() {
		if err := cw.Start(ctx); err != nil {
			log.Errorf("K8s Cloud Operator certificate watcher exited with error: %v", err)
		}
	}()

	profile, profileErr := tlsprofile.ProfileFromEnv()
	if profileErr != nil {
		log.Warnf("%v; using default TLS profile %q for key exchange groups", profileErr, profile)
	}
	baseTLSConfig := func(clientCAs *x509.CertPool) *tls.Config {
		return &tls.Config{
			// Restrict key exchange to the (post-quantum) groups of the configured TLS profile.
			CurvePreferences: tlsprofile.ServerCurvePreferences(profile),
			MinVersion:       tls.VersionTLS12,
			CipherSuites: []uint16{
				tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_AES_128_GCM_SHA256,
				tls.TLS_AES_256_GCM_SHA384,
			},
			ClientAuth:       tls.RequireAndVerifyClientCert,
			GetCertificate:   cw.GetCertificate,
			ClientCAs:        clientCAs,
			VerifyConnection: verifyK8sCloudOperatorClientConnection,
			// Session resumption skips full certificate
			// re-verification, which would let a client that completed a
			// handshake before a CA rotation keep reconnecting afterwards
			// without ever going through GetConfigForClient/VerifyConnection
			// again - defeating the point of fetching a fresh CA pool per
			// handshake. Disabling it forces every connection through a full
			// handshake.
			SessionTicketsDisabled: true,
		}
	}

	initialCACertPool, err := cw.GetCACertPool()
	if err != nil {
		return nil, fmt.Errorf("failed to load K8s Cloud Operator CA certificate: %w", err)
	}
	tlsConfig := baseTLSConfig(initialCACertPool)
	tlsConfig.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		clientCAs, err := cw.GetCACertPool()
		if err != nil {
			return nil, err
		}
		return baseTLSConfig(clientCAs), nil
	}

	return credentials.NewTLS(tlsConfig), nil
}

// verifyK8sCloudOperatorClientConnection rejects any client certificate
// whose CommonName does not match k8sCloudOperatorClientCertCN, even if it
// chains to the trusted CA.
func verifyK8sCloudOperatorClientConnection(cs tls.ConnectionState) error {
	if len(cs.VerifiedChains) == 0 || len(cs.VerifiedChains[0]) == 0 {
		return fmt.Errorf("no verified client certificate chain")
	}
	cn := cs.VerifiedChains[0][0].Subject.CommonName
	if cn != k8sCloudOperatorClientCertCN {
		return fmt.Errorf("unauthorized client certificate CommonName: %s", cn)
	}
	return nil
}

// GetPodVMUUIDAnnotation provide the implementation the GetPodVMUUIDAnnotation
// interface method. The method return codes.NotFound only when VMUUID annotation
// is not found. For other errors like Pod not found or volume not found,
// the method will return Internal or custom error messages
func (k8sCloudOperator *k8sCloudOperator) GetPodVMUUIDAnnotation(ctx context.Context,
	req *PodListenerRequest) (*PodListenerResponse, error) {
	var (
		vmuuid   string
		err      error
		timeout  = 4 * time.Minute
		pollTime = time.Duration(getPodPollIntervalInSecs(ctx)) * time.Second
		volumeID = req.VolumeID
		nodeName = req.NodeName
	)

	log := logger.GetLogger(ctx)
	pv, err := k8sCloudOperator.getPVWithVolumeID(ctx, volumeID)
	if err != nil {
		return nil, err
	}
	if pv.Spec.ClaimRef == nil {
		return nil, logger.LogNewErrorf(log, "No Claim ref found for this PV with volumeID: %s", volumeID)
	}
	log.Infof("PV for volumeID: %s has claim: %s, claimNamespace: %s",
		volumeID, pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.Namespace)

	var podName string
	var podNamespace string
	var vmUuidAnnotationexists bool
	// Use vmUuidNotFoundError to set to false for all error paths except
	// vm-uuid annotation not found on the pod
	vmUuidNotFoundError := true
	err = wait.PollUntilContextTimeout(ctx, pollTime, timeout, true,
		func(ctx context.Context) (bool, error) {
			var pod *v1.Pod
			// Retrieve the pod name and namespace only if they are non-empty.
			// If they are already pre-populated, use them to get the pod
			// info from API server.
			if podName == "" || podNamespace == "" {
				pod, err = k8sCloudOperator.getPod(ctx, pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.Namespace, nodeName)
				if err != nil {
					log.Infof("retrying the getPod operation again with PVC: %s on namespace: %s on node: %s. Err: %+v",
						pv.Spec.ClaimRef.Name, pv.Spec.ClaimRef.Namespace, nodeName, err)
					return false, nil
				}
				if pod != nil {
					podName = pod.Name
					podNamespace = pod.Namespace
				} else {
					log.Infof("pod info is empty for PVC: %s. Retrying the operation again.",
						pv.Spec.ClaimRef.Name)
					return false, nil
				}
			}
			if pod == nil {
				pod, err = k8sCloudOperator.k8sClient.CoreV1().Pods(podNamespace).Get(ctx, podName, metav1.GetOptions{})
				if err != nil {
					if apierrors.IsNotFound(err) {
						// When the pod itself is not found in the api server, we still mark the error as
						// vmUuidNotFoundError because from GetPodVMUUIDAnnotation's perspective the final error is that
						// it could not find the annotation. Also, there are no distinct notFound error codes
						// in grpc error codes. Refer - go/pkg/mod/google.golang.org/grpc@v1.27.1/codes/codes.go
						vmUuidNotFoundError = true
					} else {
						// Set vmUuidNotFoundError as false to indicate other errors
						vmUuidNotFoundError = false
					}
					return false, logger.LogNewErrorf(log,
						"Failed to get the pod with name: %s on namespace: %s using K8s Cloud Operator informer. Err: %+v",
						podName, podNamespace, err)
				}
			}
			annotations := pod.Annotations
			vmuuid, vmUuidAnnotationexists = annotations[vmUUIDLabel]
			if !vmUuidAnnotationexists {
				log.Debugf("Waiting for %s annotation in Pod: %s", vmUUIDLabel, spew.Sdump(pod))
				return false, nil
			}
			vmUuidNotFoundError = false
			log.Debugf("%s annotation with value: %s found in Pod: %s", vmUUIDLabel, vmuuid, spew.Sdump(pod))
			return true, nil
		})
	if err != nil {
		if podName == "" {
			return nil, logger.LogNewErrorf(log,
				"failed to get Pod with PVC: %s mapping to volumeID: %s"+
					" on namespace: %s on node: %s. Err: %+v",
				pv.Spec.ClaimRef.Name, volumeID, pv.Spec.ClaimRef.Namespace,
				nodeName, err)
		}
		// vmUuidNotFoundError not set indicates errors other than annotation not found
		if vmUuidNotFoundError && !vmUuidAnnotationexists {
			return nil, logger.LogNewErrorCodef(log, codes.NotFound,
				"Unable to find %s annotation on pod with name: %s in namespace: %s. Err: %+v",
				vmUUIDLabel, podName, podNamespace, err)
		}
		return nil, logger.LogNewErrorf(log,
			"Unable to find annotation %s on pod %s in namespace %s in timeout: %d. Err: %+v",
			vmUUIDLabel, podName, podNamespace, timeout, err)
	}

	log.Infof("Found the %s: %s annotation on Pod: %s referring to VolumeID: %s running on node: %s",
		vmUUIDLabel, vmuuid, podName, volumeID, nodeName)
	response := PodListenerResponse{VmuuidAnnotation: vmuuid}
	return &response, nil
}

// getPodPollIntervalInSecs return the Poll interval in secs to query the
// Pod Info from API server.
// If environment variable POD_POLL_INTERVAL_SECONDS is set and valid,
// return the interval value read from environment variable
// otherwise, use the default value 30 minutes
func getPodPollIntervalInSecs(ctx context.Context) int {
	log := logger.GetLogger(ctx)
	podPollIntervalInSec := defaultPodPollIntervalInSec
	if v := os.Getenv("POD_POLL_INTERVAL_SECONDS"); v != "" {
		if value, err := strconv.Atoi(v); err == nil {
			if value <= 0 {
				log.Warnf("Poll Interval to query Pod Info: POD_POLL_INTERVAL_SECONDS=%s is invalid, use default %d",
					v, defaultPodPollIntervalInSec)
			} else {
				podPollIntervalInSec = value
				log.Debugf("Poll Interval to query the Pod Info from API server is set to %d seconds", podPollIntervalInSec)
			}
		} else {
			log.Warnf("Poll Interval to query Pod Info: PODVM_POLL_INTERVAL_SECONDS=%s is invalid, use default", v)
		}
	}
	return podPollIntervalInSec
}

// getPVWithVolumeID queries API server to get PV referring to the given
// volumeID.
func (k8sCloudOperator *k8sCloudOperator) getPVWithVolumeID(ctx context.Context,
	volumeID string) (*v1.PersistentVolume, error) {
	log := logger.GetLogger(ctx)
	allPVs, err := k8sCloudOperator.k8sClient.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Errorf("failed to retrieve all PVs from API server")
		return nil, err
	}
	for _, pv := range allPVs.Items {
		// Verify if it is vsphere block driver and volumehandle matches the
		// volume ID.
		if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == csitypes.Name && pv.Spec.CSI.VolumeHandle == volumeID {
			log.Debugf("Found PV: %+v referring to volume ID: %s", pv, volumeID)
			return &pv, nil
		}
	}
	return nil, logger.LogNewErrorf(log, "no PersistentVolume with CSI volume handle %s found for this driver",
		volumeID)
}

// getPod returns the pod spec for the pod satisfying the below conditions.
//  1. Pod Scheduled on node with name "nodeName".
//  2. Pod is in pending state in the same namespace as pvc specified using
//     "pvcNamespace".
//  3. Pod has a volume with name "pvcName" associated with it.
func (k8sCloudOperator *k8sCloudOperator) getPod(ctx context.Context, pvcName string, pvcNamespace string,
	nodeName string) (*v1.Pod, error) {
	log := logger.GetLogger(ctx)
	pods, err := k8sCloudOperator.k8sClient.CoreV1().Pods(pvcNamespace).List(ctx, metav1.ListOptions{
		FieldSelector: fields.AndSelectors(
			fields.SelectorFromSet(fields.Set{"spec.nodeName": string(nodeName)}),
			fields.SelectorFromSet(fields.Set{"status.phase": string(api.PodPending)})).String(),
	})

	if err != nil {
		return nil, logger.LogNewErrorf(log, "Cannot find pod with namespace: %s running on node: %s with error %+v",
			pvcNamespace, nodeName, err)
	}
	log.Debugw("Returned pods running on node", "pods", pods, "namespace", pvcNamespace, "nodeName", nodeName)

	// Identify the pod that a volume with name "pvcName" associated with it.
	for _, pod := range pods.Items {
		for _, volume := range pod.Spec.Volumes {
			pvClaim := volume.VolumeSource.PersistentVolumeClaim
			if pvClaim != nil && pvClaim.ClaimName == pvcName {
				log.Debugf("Returned pod: %s", spew.Sdump(&pod))
				log.Infof("Returned pod: %s/%s with pvClaim name: %s running on node: %s",
					pod.Name, pod.Namespace, pvcName, nodeName)
				return &pod, nil
			}
		}
	}

	return nil, logger.LogNewErrorf(log, "Cannot find a Pending pod that uses PVC %s in namespace %s on node %s",
		pvcName, pvcNamespace, nodeName)
}

// GetHostAnnotation provide the implementation for the GetHostAnnotation
// interface method.
func (k8sCloudOperator *k8sCloudOperator) GetHostAnnotation(ctx context.Context,
	req *HostAnnotationRequest) (*HostAnnotationResponse, error) {
	var (
		key      = req.AnnotationKey
		nodeName = req.HostName
	)
	log := logger.GetLogger(ctx)
	node, err := k8sCloudOperator.k8sClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		log.Errorf("failed to get the node object for node %s: %s", nodeName, err)
		return nil, err
	}
	hostMoid, ok := node.Annotations[key]
	if !ok {
		log.Errorf("failed to get the node annotation for the key %s: %s", key, err)
		return nil, err
	}
	log.Infof("Found the %s: %s annotation on Node: %s", key, hostMoid, nodeName)
	response := &HostAnnotationResponse{
		AnnotationValue: hostMoid,
	}
	return response, nil
}

// Response of PlacePersistenceVolumeClaim RPC call include only success tag.
// Case 1: pvc does not have a storage pool annotation and does not need a
//
//	storage pool annotation.
//
// Case 2: pvc already has a annotation.
// Case 3: pvc needs a storage pool annotation and we cant find one.
// Case 4: pvc needs an annotation and we can find one.
// Everything other than case 3 is success.
func (k8sCloudOperator *k8sCloudOperator) PlacePersistenceVolumeClaim(ctx context.Context,
	req *PVCPlacementRequest) (*PVCPlacementResponse, error) {

	log := logger.GetLogger(ctx)
	out := &PVCPlacementResponse{
		PlaceSuccess: false,
	}
	if req == nil || req.Name == "" || req.Namespace == "" {
		log.Errorf("no right inputs given to PlacePersistenceVolumeClaim")
		return out, nil
	}

	pvc, err := k8sCloudOperator.k8sClient.CoreV1().PersistentVolumeClaims(
		req.Namespace).Get(ctx, req.Name, metav1.GetOptions{})
	if err != nil {
		log.Errorf("Fail to retrieve targeted PVC %s from API server with error %s", pvc, err)
		return out, err
	}

	scName, err := GetSCNameFromPVC(pvc)
	if err != nil {
		log.Errorf("Fail to get Storage class name from PVC with %+v", err)
		return out, err
	}

	sc, err := k8sCloudOperator.k8sClient.StorageV1().StorageClasses().Get(ctx, scName, metav1.GetOptions{})
	if err != nil {
		return out, err
	}

	spTypes, present := sc.Annotations[spTypeAnnotationKey]
	if !present || (!strings.Contains(spTypes, vsanDirectType) && !strings.Contains(spTypes, vsanSnaType)) {
		log.Debug("storage class is not of type vsan direct or vsan-sna, aborting placement")
		return out, nil
	}

	// Abort placement if the storage class has Immediate volume binding and
	// nodeAffinity PVC annotation is not specified.
	if *sc.VolumeBindingMode != storagev1.VolumeBindingWaitForFirstConsumer {
		if _, ok := pvc.ObjectMeta.Annotations[nodeAffinityAnnotationKey]; !ok {
			log.Debugf("Aborting placement for PVC[%s] as neither volume binding of the storage class is [%s] "+
				"nor nodeAffinity PVC annotation is specified", pvc.Name, storagev1.VolumeBindingWaitForFirstConsumer)
			return out, nil
		}
	}

	log.Debugf("Enter placementEngine %s", req)
	err = PlacePVConStoragePool(ctx, k8sCloudOperator.k8sClient, req.AccessibilityRequirements, pvc, spTypes)
	if err != nil {
		log.Errorf("Failed to place this PVC on sp with error %s", err)
		return out, err
	}

	log.Debugf("End placementEngine")
	out.PlaceSuccess = true
	return out, err
}

// GetStorageVMotionPlan provide the implementation for the GetHostAnnotation
// interface method. It creates a storage vMotion plan as a map where keys are
// PVs residing in the specified vSAN Direct Datastore and values are other
// vSAN Direct Datastores into which the PV should be migrated.
func (k8sCloudOperator *k8sCloudOperator) GetStorageVMotionPlan(ctx context.Context,
	req *StorageVMotionRequest) (*StorageVMotionResponse, error) {
	log := logger.GetLogger(ctx)
	out := &StorageVMotionResponse{
		SvMotionPlan: nil,
	}
	if req == nil || req.StoragePoolName == "" {
		log.Errorf("no right inputs given to GetStorageVMotionPlan")
		return out, fmt.Errorf("malformed request provided to GetStorageVMotionPlan: the request must be non-nil " +
			"and have a non-empty StoragePoolName")
	}
	log.Debugf("received GetStorageVMotionPlan for StoragePool %v and maintenance mode %v",
		req.StoragePoolName, req.MaintenanceMode)
	svMotionPlan, err := GetSVMotionPlan(ctx, k8sCloudOperator.k8sClient, req.StoragePoolName, req.MaintenanceMode)
	if err != nil {
		log.Errorf("Failed to get SvMotion plan. Error: %v", err)
		return out, err
	}
	out.SvMotionPlan = svMotionPlan
	return out, nil
}
