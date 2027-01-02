package admissionhandler

import (
	"context"
	"crypto/tls"

	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"

	vmoperatortypes "github.com/vmware-tanzu/vm-operator/api/v1alpha2"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco/k8sorchestrator"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crConfig "sigs.k8s.io/controller-runtime/pkg/client/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/manager/signals"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"

	apitypes "k8s.io/apimachinery/pkg/types"
	cnsoperatorapis "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator"
	cnsfileaccessconfigv1alpha1 "sigs.k8s.io/vsphere-csi-driver/v3/pkg/apis/cnsoperator/cnsfileaccessconfig/v1alpha1"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/cns-lib/crypto"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/utils"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
	k8s "sigs.k8s.io/vsphere-csi-driver/v3/pkg/kubernetes"
)

const (
	ValidationWebhookPath            = "/validate"
	MutationWebhookPath              = "/mutate"
	DefaultWebhookPort               = 9883
	DefaultWebhookMetricsBindAddress = "0"
	DefaultWebhookCertDir            = "/etc/vmware/wcp/webhook-certs"
	devopsUserLabelKey               = "cns.vmware.com/user-created"
	vmUIDLabelKey                    = "cns.vmware.com/vm-uid"
	pvcUIDLabelKey                   = "cns.vmware.com/pvc-uid"
)

var (
	// This client is generated in the kubeadm bootstrap stages
	// using the kubernetes CA
	webhookClientCAFile        = "client-ca/ca.crt"
	webhookClientCertificateCN = "apiserver-webhook-client"
)

func getWebhookPort() int {
	portStr, ok := os.LookupEnv("CNSCSI_WEBHOOK_SERVICE_CONTAINER_PORT")
	if !ok {
		return DefaultWebhookPort
	}

	result, err := strconv.ParseInt(portStr, 0, 0)
	if err != nil {
		panic(fmt.Sprintf("malformed configuration: CNSCSI_WEBHOOK_SERVICE_CONTAINER_PORT, expected int: %v", err))
	}

	return int(result)
}

func getMetricsBindAddress() string {
	metricsAddr, ok := os.LookupEnv("CNSCSI_WEBHOOK_SERVICE_METRICS_BIND_ADDR")
	if !ok {
		return DefaultWebhookMetricsBindAddress
	}

	return metricsAddr
}

func supervisorWebhookScheme(byok bool) (*runtime.Scheme, error) {
	var scheme *runtime.Scheme
	var err error
	if byok {
		scheme, err = crypto.NewK8sScheme()
	} else {
		scheme = runtime.NewScheme()
		err = clientgoscheme.AddToScheme(scheme)
	}
	if err != nil {
		return nil, err
	}
	return scheme, cnsoperatorapis.AddToScheme(scheme)
}

// startCNSCSIWebhookManager starts the webhook server in supervisor cluster
func startCNSCSIWebhookManager(ctx context.Context, enableWebhookClientCertVerification bool,
	commonInterface commonco.COCommonInterface) error {
	log := logger.GetLogger(ctx)

	var clientCAName string
	webhookPort := getWebhookPort()
	metricsBindAddress := getMetricsBindAddress()
	log.Infof("setting up webhook manager with webhookPort %v and metricsBindAddress %v",
		webhookPort, metricsBindAddress)

	tlsConfigOpts := []func(*tls.Config){
		func(t *tls.Config) {
			// CipherSuites allows us to specify TLS 1.2 cipher suites that have been recommended by the Security team
			t.CipherSuites = []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_AES_128_GCM_SHA256,
				tls.TLS_AES_256_GCM_SHA384}
			t.MinVersion = tls.VersionTLS12
			// Restrict key exchange to the (post-quantum) groups of the configured TLS profile.
			applyServerTLSProfile(ctx, t)
		},
	}
	// This client CA is used to verify the client connections being made to the webhook server and
	// authenticate whether a valid cert is used to contact the server.
	// Ref: https://github.com/kubernetes-sigs/controller-runtime/blob/main/pkg/webhook/server.go#L220-L235
	if enableWebhookClientCertVerification {
		// set the copied file as the client CA
		clientCAName = webhookClientCAFile
		tlsConfigOpts = append(tlsConfigOpts, setVerifyPeerCertificate)
	}
	scheme, err := supervisorWebhookScheme(featureGateByokEnabled)
	if err != nil {
		return err
	}
	mgrOpts := manager.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: metricsBindAddress,
		},
		WebhookServer: webhook.NewServer(webhook.Options{
			Port:         webhookPort,
			CertDir:      DefaultWebhookCertDir,
			TLSOpts:      tlsConfigOpts,
			ClientCAName: clientCAName,
		})}

	if featureGateByokEnabled {
		mgrOpts.Client = client.Options{
			Cache: &client.CacheOptions{
				DisableFor: []client.Object{
					&corev1.ConfigMap{},
					&corev1.Secret{},
				},
			},
		}
	}

	mgr, err := manager.New(crConfig.GetConfigOrDie(), mgrOpts)
	if err != nil {
		log.Fatal(err, "unable to set up overall controller manager")
	}

	vsphereClusterVersion, err := k8s.GetPreferredVersionForCRD(
		ctx,
		mgr.GetConfig(),
		vsphereClusterGroup,
		vsphereClusterResource,
	)
	if err != nil {
		vsphereClusterVersion = vsphereClusterDefaultVersion
		log.Warnf("Failed to discover VSphereCluster API version, falling back to %q: %+v",
			vsphereClusterVersion, err)
	}
	log.Infof("Using VSphereCluster API version: %s", vsphereClusterVersion)

	vsphereClusterInformer, err := k8s.GetDynamicInformer(ctx,
		vsphereClusterGroup, vsphereClusterVersion,
		vsphereClusterResource,
		v1.NamespaceAll, mgr.GetConfig(), true)
	if err != nil {
		return fmt.Errorf("unable to create VSphereCluster informer: %w", err)
	}
	stopCtx := signals.SetupSignalHandler()
	go func() {
		vsphereClusterInformer.Informer().Run(stopCtx.Done())
	}()

	registerSupervisorWebhooks(ctx, mgr, commonInterface, vsphereClusterCache{
		store:     vsphereClusterInformer.Informer().GetStore(),
		hasSynced: vsphereClusterInformer.Informer().HasSynced,
		version:   vsphereClusterVersion,
	})

	if err = mgr.Start(stopCtx); err != nil {
		return fmt.Errorf("unable to run the webhook manager: %w", err)
	}

	return nil
}

func registerSupervisorWebhooks(ctx context.Context, mgr manager.Manager,
	commonInterface commonco.COCommonInterface, clusters vsphereClusterCache) {
	log := logger.GetLogger(ctx)
	k8sClient := mgr.GetClient()
	cryptoClient := crypto.NewClient(ctx, k8sClient)

	log.Infof("registering validating webhook with the endpoint %v", ValidationWebhookPath)

	webhookServer := mgr.GetWebhookServer()

	webhookServer.Register(ValidationWebhookPath, &webhook.Admission{Handler: &CSISupervisorWebhook{
		Client:                  k8sClient,
		apiReader:               mgr.GetAPIReader(),
		CryptoClient:            cryptoClient,
		clientConfig:            mgr.GetConfig(),
		coCommonInterface:       commonInterface,
		vsphereClusterStore:     clusters.store,
		vsphereClusterHasSynced: clusters.hasSynced,
		vsphereClusterVersion:   clusters.version,
	}})

	log.Infof("registering mutation webhook with the endpoint %v", MutationWebhookPath)
	webhookServer.Register(MutationWebhookPath, &webhook.Admission{Handler: &CSISupervisorMutationWebhook{
		Client:                  k8sClient,
		CryptoClient:            cryptoClient,
		coCommonInterface:       commonInterface,
		vsphereClusterStore:     clusters.store,
		vsphereClusterHasSynced: clusters.hasSynced,
		vsphereClusterVersion:   clusters.version,
	}})

	// This path is registered whether or not the attached-disk snapshot protection capability is on.
	// The webhook configuration that sends requests here is part of the shipped manifest and cannot
	// depend on the capability, so the API server calls the path either way. An unregistered path
	// would answer 404, and the API server would fail open with an error log line and a metric
	// increment for every pvCSI update of a VKS node VM. The handler checks the capability itself
	// and returns Allowed with no patch.
	log.Infof("registering VirtualMachine mutation webhook with the endpoint %v", MutateVirtualMachineWebhookPath)
	webhookServer.Register(MutateVirtualMachineWebhookPath, &webhook.Admission{
		Handler: &CSISupervisorVMMutationWebhook{
			Client:                  k8sClient,
			vsphereClusterStore:     clusters.store,
			vsphereClusterHasSynced: clusters.hasSynced,
			vsphereClusterVersion:   clusters.version,
		}})
}

var _ admission.Handler = &CSISupervisorWebhook{}

type CSISupervisorWebhook struct {
	client.Client
	apiReader               client.Reader
	CryptoClient            crypto.Client
	clientConfig            *rest.Config
	coCommonInterface       commonco.COCommonInterface
	vsphereClusterStore     cache.Store
	vsphereClusterHasSynced cache.InformerSynced
	vsphereClusterVersion   string
}

func (h *CSISupervisorWebhook) Handle(ctx context.Context, req admission.Request) (resp admission.Response) {
	log := logger.GetLogger(ctx)
	log.Debugf("CNS-CSI validation webhook handler called with request: %s/%s", req.Name, req.Namespace)
	defer log.Debugf("CNS-CSI validation webhook handler completed for the request: %s/%s",
		req.Name, req.Namespace)

	if (req.Resource.Group == cnsoperatorapis.GroupName &&
		req.Resource.Resource == cnsoperatorapis.CnsVolumePolicySyncItemPlural) ||
		(req.Kind.Group == cnsoperatorapis.GroupName && req.Kind.Kind == policySyncItemKind) {
		return ValidatePolicySyncItem(ctx, h.apiReader, req)
	}

	resp = admission.Allowed("")
	if req.Kind.Kind == "PersistentVolumeClaim" {
		if featureGateByokEnabled {
			resp = validatePVCRequestForCrypto(ctx, h.CryptoClient, req)
			if !resp.Allowed {
				return
			}
			resp = validateLinkedCloneCrypto(ctx, h.CryptoClient, h.coCommonInterface, req)
			if !resp.Allowed {
				return
			}
		}
		if featureGateTKGSHaEnabled {
			resp = validatePVCAnnotationForTKGSHA(ctx, req)
			if !resp.Allowed {
				return
			}
		}
		resp = validatePVCAnnotationForVolumeHealth(ctx, req)
		if !resp.Allowed {
			return
		}
		resp = validatePVCAnnotationForLinkedCloneFallback(ctx, req)
		if !resp.Allowed {
			return
		}
		if featureIsVsanFileVolumeServiceEnabled {
			resp = validatePVCLabelForFileStore(ctx, req)
			if !resp.Allowed {
				return
			}
		}
		if featureGateBlockVolumeSnapshotEnabled {
			admissionResp := validatePVC(ctx, &req.AdmissionRequest)
			resp.AdmissionResponse = *admissionResp.DeepCopy()
		}
	} else if req.Kind.Kind == "CnsFileAccessConfig" {
		if featureFileVolumesWithVmServiceEnabled {
			switch req.Operation {
			case admissionv1.Create:
				cache := vsphereClusterCache{
					store:     h.vsphereClusterStore,
					hasSynced: h.vsphereClusterHasSynced,
					version:   h.vsphereClusterVersion,
				}
				admissionResp := validateCreateCnsFileAccessConfig(ctx, h.clientConfig, &req.AdmissionRequest,
					h.Client, cache)
				resp.AdmissionResponse = *admissionResp.DeepCopy()
			case admissionv1.Delete:
				cache := vsphereClusterCache{
					store:     h.vsphereClusterStore,
					hasSynced: h.vsphereClusterHasSynced,
					version:   h.vsphereClusterVersion,
				}
				admissionResp := validateDeleteCnsFileAccessConfig(ctx, h.clientConfig, &req.AdmissionRequest,
					h.Client, cache)
				resp.AdmissionResponse = *admissionResp.DeepCopy()
			}
		}
	} else if req.Kind.Kind == "VolumeSnapshot" {
		if featureIsLinkedCloneSupportEnabled {
			admissionResp := validateSnapshotOperationSupervisorRequest(ctx, &req.AdmissionRequest)
			resp.AdmissionResponse = *admissionResp.DeepCopy()
		}
	}
	return
}

var _ admission.Handler = &CSISupervisorMutationWebhook{}

type CSISupervisorMutationWebhook struct {
	client.Client
	CryptoClient            crypto.Client
	coCommonInterface       commonco.COCommonInterface
	vsphereClusterStore     cache.Store
	vsphereClusterHasSynced cache.InformerSynced
	vsphereClusterVersion   string
}

func (h *CSISupervisorMutationWebhook) Handle(ctx context.Context, req admission.Request) admission.Response {
	log := logger.GetLogger(ctx)
	log.Debugf("CNS-CSI mutation webhook handler called with request: %s/%s", req.Name, req.Namespace)
	defer log.Debugf("CNS-CSI mutation webhook handler completed for the request: %s/%s",
		req.Name, req.Namespace)

	if req.Kind.Kind == "PersistentVolumeClaim" {
		switch req.Operation {
		case admissionv1.Create:
			return h.mutateNewPVC(ctx, req)
		}
	} else if req.Kind.Kind == "CnsFileAccessConfig" {
		if featureFileVolumesWithVmServiceEnabled {
			switch req.Operation {
			case admissionv1.Create:
				return h.mutateNewCnsFileAccessConfig(ctx, req)
			}
		}
	}

	return admission.Allowed("")
}

// getVmUID returns the VM UID for the given VM
func getVmUID(ctx context.Context,
	vmName string, namespace string) (string, error) {
	log := logger.GetLogger(ctx)

	restClientConfig, err := k8s.GetKubeConfig(ctx)
	if err != nil {
		log.Errorf("failed to initialize rest clientconfig. Error: %s", err)
		return "", err
	}

	vmOperatorClient, err := k8s.NewClientForGroup(ctx, restClientConfig, vmoperatortypes.GroupName)
	if err != nil {
		log.Error("failed to initialize vmOperatorClient. Error: %s", err)
		return "", err
	}

	vm, _, err := getVirtualMachine(ctx, vmOperatorClient, vmName, namespace)
	if err != nil {
		log.Error("failed to get virtualmachine. Error: %s", err)
		return "", err
	}

	log.Infof("Found UID %s for VM %s", string(vm.ObjectMeta.UID), vm.Name)
	return string(vm.ObjectMeta.UID), nil
}

// getVirtualMachine returns the VM object for the given vmName and namespace.
func getVirtualMachine(ctx context.Context, vmOperatorClient client.Client,
	vmName string, namespace string) (*vmoperatortypes.VirtualMachine, string, error) {
	log := logger.GetLogger(ctx)
	vmKey := apitypes.NamespacedName{
		Namespace: namespace,
		Name:      vmName,
	}
	virtualMachine, apiVersion, err := utils.GetVirtualMachine(ctx,
		vmKey, vmOperatorClient)
	if err != nil {
		log.Error("failed to get virtualmachine instance for the VM with name: %q. Error: %+v", vmName, err)
		return nil, apiVersion, err
	}
	return virtualMachine, apiVersion, nil
}

// getPVCUID retrieves the UID of a PersistentVolumeClaim by name and namespace.
func getPVCUID(ctx context.Context, pvcName, namespace string) (string, error) {
	log := logger.GetLogger(ctx)

	k8sClient, err := k8s.NewClient(ctx)
	if err != nil {
		log.Errorf("failed to create k8s client. Errror: %s", err)
		return "", err
	}

	pvc, err := k8sClient.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName,
		v1.GetOptions{})
	if err != nil {
		log.Errorf("failed to obtain PVC %s. Errror: %s", pvcName, err)
		return "", err
	}

	log.Infof("Found UID %s for PVC %s", string(pvc.UID), pvcName)
	return string(pvc.UID), nil
}

// mutateNewCnsFileAccessConfig adds devops label on a CnsFileAccessConfig CR
// if it is being created by a devops user.
func (h *CSISupervisorMutationWebhook) mutateNewCnsFileAccessConfig(ctx context.Context,
	req admission.Request) admission.Response {
	log := logger.GetLogger(ctx)

	newCnsFileAccessConfig := cnsfileaccessconfigv1alpha1.CnsFileAccessConfig{}
	if err := json.Unmarshal(req.Object.Raw, &newCnsFileAccessConfig); err != nil {
		return admission.Errored(http.StatusInternalServerError,
			fmt.Errorf("failed to decode the request object for CnsFileAccessConfig %s: %w",
				admissionObjectRef(req), err))
	}

	// If CR is created by CSI service account, do not add devops label.
	cache := vsphereClusterCache{
		store:     h.vsphereClusterStore,
		hasSynced: h.vsphereClusterHasSynced,
		version:   h.vsphereClusterVersion,
	}
	isPvCSIServiceAccount, err := validatePvCSIServiceAccount(ctx, req.UserInfo.Username, h.Client, cache)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError,
			fmt.Errorf("failed to check the requesting user for CnsFileAccessConfig %s: %w",
				admissionObjectRef(req), err))
	}

	if isPvCSIServiceAccount {
		log.Infof("Skip mutating CnsFileAccessConfig instance %s for PVCSI service account user",
			newCnsFileAccessConfig.Name)
		return admission.Allowed("")
	}

	if newCnsFileAccessConfig.Labels == nil {
		newCnsFileAccessConfig.Labels = make(map[string]string)
	}

	// Obtain VM's UID
	vmUID, err := getVmUID(ctx, newCnsFileAccessConfig.Spec.VMName, newCnsFileAccessConfig.Namespace)
	if err != nil {
		log.Errorf("failed to get VM UID for VM %s. Err: %s", newCnsFileAccessConfig.Spec.VMName, err)
		return admission.Errored(http.StatusInternalServerError,
			fmt.Errorf("failed to get the UID of VM %s for CnsFileAccessConfig %s: %w",
				newCnsFileAccessConfig.Spec.VMName, admissionObjectRef(req), err))
	}

	// Obtain PVC's UID
	pvcUID, err := getPVCUID(ctx, newCnsFileAccessConfig.Spec.PvcName, newCnsFileAccessConfig.Namespace)
	if err != nil {
		log.Errorf("failed to get PVC UID for PVC %s. Err: %s", newCnsFileAccessConfig.Spec.PvcName, err)
		return admission.Errored(http.StatusInternalServerError,
			fmt.Errorf("failed to get the UID of PVC %s for CnsFileAccessConfig %s: %w",
				newCnsFileAccessConfig.Spec.PvcName, admissionObjectRef(req), err))
	}

	// Add VM name and PVC name label.
	// If someone created this CR with these labels already present, CSI will overrite on them
	// with the correct values.
	newCnsFileAccessConfig.Labels[devopsUserLabelKey] = "true"
	newCnsFileAccessConfig.Labels[vmUIDLabelKey] = vmUID
	newCnsFileAccessConfig.Labels[pvcUIDLabelKey] = pvcUID

	newRawCnsFileAccessConfig, err := json.Marshal(newCnsFileAccessConfig)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}

	return admission.PatchResponseFromRaw(req.Object.Raw, newRawCnsFileAccessConfig)
}

// pvcTopologyZones parses a csi.vsphere.volume-*-topology annotation value into the
// set of "topology.kubernetes.io/zone" segments it contains. The annotation value is a
// JSON array of topology segments, e.g. [{"topology.kubernetes.io/zone":"az1"}].
func pvcTopologyZones(topologyAnnotation string) (map[string]bool, error) {
	var segments []map[string]string
	if err := json.Unmarshal([]byte(topologyAnnotation), &segments); err != nil {
		return nil, err
	}
	zones := make(map[string]bool)
	for _, seg := range segments {
		if zone := seg[corev1.LabelTopologyZone]; zone != "" {
			zones[zone] = true
		}
	}
	return zones, nil
}

// zoneIntersection returns the zones present in both accessibleZones and requestedZones.
func zoneIntersection(accessibleZones, requestedZones map[string]bool) map[string]bool {
	intersection := make(map[string]bool)
	for zone := range accessibleZones {
		if requestedZones[zone] {
			intersection[zone] = true
		}
	}
	return intersection
}

// zoneSetsEqual returns true if validZones and requestedZones contain exactly the same zones.
func zoneSetsEqual(validZones, requestedZones map[string]bool) bool {
	if len(validZones) != len(requestedZones) {
		return false
	}
	for zone := range validZones {
		if !requestedZones[zone] {
			return false
		}
	}
	return true
}

// zonesToTopologyAnnotation serializes a set of zones back into the JSON array-of-segments
// shape used by the csi.vsphere.volume-*-topology annotations, e.g.
// [{"topology.kubernetes.io/zone":"az1"},{"topology.kubernetes.io/zone":"az2"}].
func zonesToTopologyAnnotation(zones map[string]bool) (string, error) {
	zoneNames := make([]string, 0, len(zones))
	for zone := range zones {
		zoneNames = append(zoneNames, zone)
	}
	sort.Strings(zoneNames)

	segments := make([]map[string]string, 0, len(zoneNames))
	for _, zone := range zoneNames {
		segments = append(segments, map[string]string{corev1.LabelTopologyZone: zone})
	}
	raw, err := json.Marshal(segments)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (h *CSISupervisorMutationWebhook) mutateNewPVC(ctx context.Context, req admission.Request) admission.Response {
	log := logger.GetLogger(ctx)

	newPVC := &corev1.PersistentVolumeClaim{}
	if err := json.Unmarshal(req.Object.Raw, newPVC); err != nil {
		return admission.Errored(http.StatusInternalServerError,
			fmt.Errorf("failed to decode the request object for PersistentVolumeClaim %s: %w",
				admissionObjectRef(req), err))
	}

	var wasMutated bool

	if featureGateByokEnabled {
		if ok, err := setDefaultEncryptionClass(ctx, h.CryptoClient, newPVC); err != nil {
			return admission.Denied(fmt.Sprintf(
				"failed to apply the default encryption class to PersistentVolumeClaim %s: %v",
				admissionObjectRef(req), err))
		} else if ok {
			wasMutated = true
		}
	}

	isLinkedCloneReq := featureIsLinkedCloneSupportEnabled &&
		v1.HasAnnotation(newPVC.ObjectMeta, common.AnnKeyLinkedClone) &&
		newPVC.Annotations[common.AnnKeyLinkedClone] == "true"

	// Retrieve the datasource. This is a pure in-memory computation on the PVC spec
	// (no API calls), so it is safe/cheap to do for every PVC, not just linked clones.
	dataSource, err := k8sorchestrator.GetPVCDataSource(ctx, newPVC)
	if err != nil {
		return admission.Denied("failed to retrieve the PVC data source. err:" + err.Error())
	}

	if isLinkedCloneReq {
		// Set the same label
		if newPVC.Labels == nil {
			newPVC.Labels = make(map[string]string)
		}
		if _, ok := newPVC.Labels[common.LinkedClonePVCLabel]; !ok {
			newPVC.Labels[common.LinkedClonePVCLabel] = newPVC.Annotations[common.AnnKeyLinkedClone]
			wasMutated = true
		}
	}

	// Propagate the source snapshot's accessible topology onto this PVC's requested
	// topology whenever restoring from a VolumeSnapshot, not just for linked clones. This
	// lets vm-operator (via csi.vsphere.volume-requested-topology) constrain the consuming
	// VM's placement to a zone where the snapshot's data is actually reachable, instead of
	// only discovering the mismatch when CreateVolume later fails against CNS.
	if dataSource != nil && dataSource.Kind == "VolumeSnapshot" && dataSource.Namespace != newPVC.Namespace {
		// spec.dataSourceRef.namespace is user-controlled and is not authorized by a
		// ReferenceGrant at this point. Never read objects from another namespace on the
		// requester's behalf, otherwise the deny messages and the propagated topology
		// annotation leak metadata about that namespace.
		return admission.Denied("VolumeSnapshot data source must be in the same namespace as the PVC")
	}

	if dataSource != nil && dataSource.Kind == "VolumeSnapshot" {
		volumeSnapshotNamespace, volumeSnapshotName := dataSource.Namespace, dataSource.Name
		// Retrieve the source PVC
		sourcePVC, err := h.coCommonInterface.GetVolumeSnapshotPVCSource(ctx, volumeSnapshotNamespace,
			volumeSnapshotName)
		if err != nil {
			if isLinkedCloneReq {
				return admission.Denied("failed to retrieve the linked clone source PVC. err:" + err.Error())
			}
			// Best-effort for a plain restore: if the source PVC can't be resolved, skip
			// propagating the topology hint rather than blocking the request.
			log.Warnf("failed to retrieve source PVC for volumesnapshot %s/%s, skipping requested-topology "+
				"propagation for PVC %s/%s. err: %v", volumeSnapshotNamespace, volumeSnapshotName,
				newPVC.Namespace, newPVC.Name, err)
		} else if sourcePVCAccessibility, ok := sourcePVC.Annotations[common.AnnVolumeAccessibleTopology]; !ok {
			if isLinkedCloneReq {
				errMsg := fmt.Sprintf("source PVC %s/%s does not have volume accessibility annotation %s"+
					" set, cannot determine accessibility requirement for linked clone PVC %s/%s",
					sourcePVC.Namespace, sourcePVC.Name, common.AnnVolumeAccessibleTopology,
					newPVC.Namespace, newPVC.Name)
				return admission.Denied(errMsg)
			}
			// Best-effort for a plain restore: no accessibility info available to propagate.
		} else if sourceHost := h.sourceBackingHost(ctx, sourcePVC); sourceHost != "" {
			// HostLocalStorage + PodVM v2 with a host-local source
			mutated, resp := h.mutateHostLocalRestoreTopology(ctx, newPVC, sourcePVC, sourcePVCAccessibility,
				sourceHost, isLinkedCloneReq)
			if resp != nil {
				return *resp
			}
			wasMutated = wasMutated || mutated
		} else {
			// Case-1: If the PVC has "csi.vsphere.volume-requested-topology" annotation:
			// - Validate that it overlaps with the source PVC's accessible zones, fail the
			//   request if not; otherwise narrow the annotation down to just the overlap.
			//   Neither side is necessarily a single zone: the requested annotation may
			//   legitimately list more zones than the source is accessible from (e.g. an
			//   unnarrowed candidate list), and the source may legitimately be accessible
			//   from more zones than were requested (e.g. a datastore shared across zones).
			//   Only the overlap is guaranteed to be both requested and reachable.
			// Case-2: If the PVC does NOT have "csi.vsphere.volume-requested-topology" annotation:
			// - Add the source PVC's accessible topology as-is, so the consuming VM can only
			//   be placed where the snapshot's data is reachable.
			hasTopologyRequirement := v1.HasAnnotation(newPVC.ObjectMeta, common.AnnGuestClusterRequestedTopology)
			if hasTopologyRequirement {
				newPVCAccessibility := newPVC.Annotations[common.AnnGuestClusterRequestedTopology]
				requestedZones, err := pvcTopologyZones(newPVCAccessibility)
				if err != nil {
					return admission.Denied("failed to parse " + common.AnnGuestClusterRequestedTopology +
						". err:" + err.Error())
				}
				accessibleZones, err := pvcTopologyZones(sourcePVCAccessibility)
				if err != nil {
					return admission.Denied("failed to parse " + common.AnnVolumeAccessibleTopology +
						". err:" + err.Error())
				}
				if len(requestedZones) == 0 || len(accessibleZones) == 0 {
					// Topology annotations may legitimately carry only non-zone segments, e.g. a
					// host-scoped topology for host-local storage. There is no zone constraint to
					// compare in that case, so leave the request alone rather than denying it.
					log.Infof("no zone segments to compare for PVC %s/%s (requested: %s, accessible: %s), "+
						"skipping zone validation", newPVC.Namespace, newPVC.Name,
						newPVCAccessibility, sourcePVCAccessibility)
				} else if validZones := zoneIntersection(accessibleZones, requestedZones); len(validZones) == 0 {
					// No zone satisfies both what was requested and where the source snapshot
					// is actually accessible.
					errMsg := fmt.Sprintf("expected accessibility requirement to overlap with the source "+
						"snapshot's accessible zones: %s but got %s, volumes restored from a snapshot must "+
						"request a zone where the source snapshot is accessible, if unset, it will be "+
						"automatically chosen", sourcePVCAccessibility, newPVCAccessibility)
					return admission.Denied(errMsg)
				} else if !zoneSetsEqual(validZones, requestedZones) {
					// The requested zones included some the source isn't actually accessible
					// from (e.g. an unnarrowed candidate list); narrow the annotation down to
					// just the overlap so downstream CreateVolume pins to a zone that is both
					// requested and reachable.
					narrowedTopology, err := zonesToTopologyAnnotation(validZones)
					if err != nil {
						return admission.Denied("failed to construct narrowed " +
							common.AnnGuestClusterRequestedTopology + ". err:" + err.Error())
					}
					newPVC.Annotations[common.AnnGuestClusterRequestedTopology] = narrowedTopology
					wasMutated = true
				}
			} else {
				// If not present, set it as the same as the source PVC
				if newPVC.Annotations == nil {
					newPVC.Annotations = make(map[string]string)
				}
				newPVC.Annotations[common.AnnGuestClusterRequestedTopology] = sourcePVCAccessibility
				wasMutated = true
			}
		}
	} else if isLinkedCloneReq {
		return admission.Denied(fmt.Sprintf(
			"linked clone PVC %s/%s does not have a volumesnapshot data source",
			newPVC.Namespace, newPVC.Name))
	}

	if !wasMutated {
		return admission.Allowed("")
	}

	newRawPVC, err := json.Marshal(newPVC)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}

	return admission.PatchResponseFromRaw(req.Object.Raw, newRawPVC)
}

// setVerifyPeerCertificate func sets VerifyPeerCertificate function to be used to
// verify webhook client i.e. APIserver certificate during connection to CSI webhook server
func setVerifyPeerCertificate(cfg *tls.Config) {
	cfg.VerifyPeerCertificate = func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
		if len(verifiedChains) == 0 || len(verifiedChains[0]) == 0 {
			return fmt.Errorf("no verified chains")
		}
		cert := verifiedChains[0][0]
		if cert.Subject.CommonName != webhookClientCertificateCN {
			return fmt.Errorf("unauthorized client CN: %s", cert.Subject.CommonName)
		}
		return nil
	}
}

// admissionObjectRef returns "namespace/name" for the object in an admission request. The name is
// empty on CREATE requests that rely on generateName, so a placeholder is used in that case.
func admissionObjectRef(req admission.Request) string {
	if req.Name == "" {
		return req.Namespace + "/<name generated on create>"
	}
	return req.Namespace + "/" + req.Name
}
