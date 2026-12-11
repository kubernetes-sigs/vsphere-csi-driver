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

package admissionhandler

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"

	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/fsnotify/fsnotify"
	"github.com/go-logr/zapr"
	cnstypes "github.com/vmware/govmomi/cns/types"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	cr_log "sigs.k8s.io/controller-runtime/pkg/log"
	cnsconfig "sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/tlsprofile"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/common/commonco"
	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/csi/service/logger"
)

type (
	parameterSet map[string]struct{}
)

// Has checks if specified paramName present in the paramSet.
func (paramSet parameterSet) Has(paramName string) bool {
	_, ok := paramSet[paramName]
	return ok
}

var (
	server *http.Server
	cfg    *config
	// COInitParams stores the input params required for initiating the
	// CO agnostic orchestrator in the admission handler package.
	COInitParams                           *interface{}
	featureGateBlockVolumeSnapshotEnabled  bool
	featureGateTKGSHaEnabled               bool
	featureGateByokEnabled                 bool
	featureFileVolumesWithVmServiceEnabled bool
	featureIsSharedDiskEnabled             bool
	featureIsLinkedCloneSupportEnabled     bool
	featureIsVACPolicyMutabilityEnabled    bool
	featureIsVsanFileVolumeServiceEnabled  bool
	featureIsGuestNFSVolumeEnabled         bool
	// honorLinkedCloneFallback is whether the webhooks trust the record of a full clone created for a linked clone
	// request (common.AnnKeyLinkedCloneFallback): a PVC that has it is not handled as a linked clone. The supervisor
	// always trusts it, whatever its FSS common.LinkedCloneFullCloneFallback, which only gates new fallbacks. The guest
	// cluster trusts it when that FSS is on in both pvCSI and the supervisor.
	honorLinkedCloneFallback bool
	// featureIsAttachedDiskSnapshotProtectionEnabled is read once at webhook startup; the
	// webhook container restarts through late enablement when the capability turns on.
	featureIsAttachedDiskSnapshotProtectionEnabled bool
)

// initWorkloadFSSFlag sets the given flag from the current state of the given Workload (Supervisor)
// capability, and starts a late-enablement watcher (which will restart the container) when the
// capability is not yet active.
func initWorkloadFSSFlag(ctx context.Context, containerOrchestratorUtility commonco.COCommonInterface,
	capability string, flag *bool) {
	*flag = containerOrchestratorUtility.IsFSSEnabled(ctx, capability)
	if !*flag {
		go containerOrchestratorUtility.HandleLateEnablementOfCapability(ctx, cnstypes.CnsClusterFlavorWorkload,
			capability, "", "")
	}
}

// watchConfigChange watches on the webhook configuration directory for changes
// like cert, key etc. This is required for certificate rotation.
func watchConfigChange(enableWebhookClientCertVerification bool) {
	ctx, log := logger.GetNewContextWithLogger()
	cfg, err := getWebHookConfig(ctx)
	if err != nil {
		log.Fatalf("failed to get webhook config. err: %v", err)
	}
	log.Debugf("Webhook config: %v", cfg)
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		log.Fatalf("failed to create fsnotify watcher. err=%v", err)
	}
	go func() {
		for {
			var restartWebHookError error
			log.Debugf("Waiting for event on fsnotify watcher")
			select {
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				log.Debugf("fsnotify event: %q", event.String())
				if event.Op&fsnotify.Remove == fsnotify.Remove {
					log.Infof("Restarting webhook server with new config")
					errChan := make(chan error)
					go func() {
						err := restartWebhookServer(ctx, enableWebhookClientCertVerification)
						if err != nil {
							errChan <- err
							return
						}
					}()
					restartWebHookError = <-errChan
					if restartWebHookError != nil {
						log.Errorf("failed to restart webhook server. err: %v", err)
					}
				}
			case err, ok := <-watcher.Errors:
				if !ok {
					log.Errorf("fsnotify error: %+v", err)
					return
				}
			}
			log.Debugf("fsnotify event processed")
		}
	}()
	webHookConfigPath := os.Getenv(envWebHookConfigPath)
	if webHookConfigPath == "" {
		webHookConfigPath = defaultWebHookConfigPath
	}
	err = watcher.Add(webHookConfigPath)
	if err != nil {
		log.Fatalf("failed to watch on path: %q. err=%v", webHookConfigPath, err)
	}
}

// StartWebhookServer starts the webhook server.
func StartWebhookServer(ctx context.Context, enableWebhookClientCertVerification bool) error {
	log := logger.GetLogger(ctx)
	cr_log.SetLogger(zapr.NewLogger(log.Desugar()))

	var stopCh = make(chan bool)
	var err error
	var clusterFlavor cnstypes.CnsClusterFlavor
	var containerOrchestratorUtility commonco.COCommonInterface
	clusterFlavor, err = cnsconfig.GetClusterFlavor(ctx)
	if err != nil {
		log.Errorf("Failed retrieving cluster flavor. Error: %v", err)
		return err
	}
	containerOrchestratorUtility, err = commonco.GetContainerOrchestratorInterface(ctx,
		common.Kubernetes, clusterFlavor, *COInitParams)
	if err != nil {
		log.Errorf("failed to get k8s interface. err: %v", err)
		return err
	}

	if clusterFlavor == cnstypes.CnsClusterFlavorWorkload {
		honorLinkedCloneFallback = true
		featureGateTKGSHaEnabled = containerOrchestratorUtility.IsFSSEnabled(ctx, common.TKGsHA)
		featureGateBlockVolumeSnapshotEnabled = containerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
		featureGateByokEnabled = containerOrchestratorUtility.IsFSSEnabled(ctx, common.BYOKEncryption)
		featureFileVolumesWithVmServiceEnabled = containerOrchestratorUtility.IsFSSEnabled(ctx,
			common.FileVolumesWithVmService)
		initWorkloadFSSFlag(ctx, containerOrchestratorUtility, common.LinkedCloneSupport,
			&featureIsLinkedCloneSupportEnabled)
		initWorkloadFSSFlag(ctx, containerOrchestratorUtility, common.SharedDiskFss,
			&featureIsSharedDiskEnabled)
		initWorkloadFSSFlag(ctx, containerOrchestratorUtility, common.VMPVCStoragePolicyMutability,
			&featureIsVACPolicyMutabilityEnabled)
		initWorkloadFSSFlag(ctx, containerOrchestratorUtility, common.VsanFileVolumeService,
			&featureIsVsanFileVolumeServiceEnabled)
		initWorkloadFSSFlag(ctx, containerOrchestratorUtility, common.SupportsAttachedDiskSnapshotProtection,
			&featureIsAttachedDiskSnapshotProtectionEnabled)
		if err := startCNSCSIWebhookManager(ctx, enableWebhookClientCertVerification,
			containerOrchestratorUtility); err != nil {
			return fmt.Errorf("unable to run the webhook manager: %w", err)
		}
	} else if clusterFlavor == cnstypes.CnsClusterFlavorGuest {
		linkedCloneCapability := false
		linkedClonePVCSIFSS := containerOrchestratorUtility.IsPVCSIFSSEnabled(ctx, common.LinkedCloneSupportFSS)
		if linkedClonePVCSIFSS {
			// Check the linked clone capability only if the internal fss is enabled.
			linkedCloneCapability = containerOrchestratorUtility.IsFSSEnabled(ctx, common.LinkedCloneSupportFSS)
		}
		featureIsLinkedCloneSupportEnabled = linkedClonePVCSIFSS && linkedCloneCapability
		honorLinkedCloneFallback = containerOrchestratorUtility.IsFSSEnabled(ctx, common.LinkedCloneFullCloneFallback)
		featureGateBlockVolumeSnapshotEnabled = containerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
		featureIsGuestNFSVolumeEnabled = containerOrchestratorUtility.IsFSSEnabled(ctx, common.GuestNFSVolume)
		vacPolicyMutabilityCapability := false
		vacPolicyMutabilityPVCSIFSS := containerOrchestratorUtility.IsPVCSIFSSEnabled(ctx,
			common.VMPVCStoragePolicyMutabilityFSS)
		if vacPolicyMutabilityPVCSIFSS {
			// Check the VAC policy mutability capability only if the internal fss is enabled.
			vacPolicyMutabilityCapability = containerOrchestratorUtility.IsFSSEnabled(ctx,
				common.VMPVCStoragePolicyMutabilityFSS)
		}
		featureIsVACPolicyMutabilityEnabled = vacPolicyMutabilityPVCSIFSS && vacPolicyMutabilityCapability
		// Start the late enablement watcher for a capability only if the PVCSI internal FSS is
		// enabled, but the current supervisor capability is disabled. Both capabilities below are
		// registered in common.WCPFeatureStatesSupportsLateEnablement, so the supervisor can turn
		// them on after this container has already started.
		lateEnablementCapabilities := make([]string, 0, 2)
		if linkedClonePVCSIFSS && !linkedCloneCapability {
			lateEnablementCapabilities = append(lateEnablementCapabilities, common.LinkedCloneSupport)
		}
		if vacPolicyMutabilityPVCSIFSS && !vacPolicyMutabilityCapability {
			lateEnablementCapabilities = append(lateEnablementCapabilities, common.VMPVCStoragePolicyMutability)
		}
		if len(lateEnablementCapabilities) > 0 {
			gcConfig, configErr := cnsconfig.GetConfig(ctx)
			if configErr != nil {
				return fmt.Errorf("failed to read config. Error: %+v", configErr)
			}
			for _, capability := range lateEnablementCapabilities {
				go containerOrchestratorUtility.HandleLateEnablementOfCapability(ctx,
					cnstypes.CnsClusterFlavorGuest, capability, gcConfig.GC.Port, gcConfig.GC.Endpoint)
			}
		}
		if featureIsLinkedCloneSupportEnabled {
			pvcsiConfigPath := cnsconfig.GetConfigPath(ctx)
			watcher, err := fsnotify.NewWatcher()
			if err != nil {
				log.Errorf("failed to create fsnotify watcher. err=%v", err)
				return err
			}
			go func() {
				for {
					log.Debugf("Waiting for event on fsnotify watcher")
					select {
					case event, ok := <-watcher.Events:
						if !ok {
							return
						}
						log.Debugf("fsnotify event: %q", event.String())
						if event.Op&fsnotify.Remove == fsnotify.Remove {
							// restart the webhook
							os.Exit(1)
						}
					case err, ok := <-watcher.Errors:
						if !ok {
							return
						}
						log.Errorf("fsnotify error: %+v", err)
					}
					log.Debugf("fsnotify event processed")
				}
			}()
			cfgDirPath := filepath.Dir(pvcsiConfigPath)
			log.Infof("Adding watch on path: %q", cfgDirPath)
			err = watcher.Add(cfgDirPath)
			if err != nil {
				log.Errorf("failed to watch on path: %q. err=%v", cfgDirPath, err)
				return err
			}
			log.Infof("Adding watch on path: %q", cnsconfig.DefaultpvCSIProviderPath)
			err = watcher.Add(cnsconfig.DefaultpvCSIProviderPath)
			if err != nil {
				log.Errorf("failed to watch on path: %q. err=%v", cnsconfig.DefaultpvCSIProviderPath, err)
				return err
			}
		}
		startPVCSIWebhookManager(ctx)
	} else if clusterFlavor == cnstypes.CnsClusterFlavorVanilla {
		if cfg == nil {
			cfg, err = getWebHookConfig(ctx)
			if err != nil {
				log.Errorf("failed to get webhook config. err: %v", err)
				return err
			}
			log.Debugf("webhook config: %v", cfg)
		}
		featureGateBlockVolumeSnapshotEnabled = containerOrchestratorUtility.IsFSSEnabled(ctx, common.BlockVolumeSnapshot)
		featureFileVolumesWithVmServiceEnabled = containerOrchestratorUtility.IsFSSEnabled(ctx,
			common.FileVolumesWithVmService)

		if featureGateBlockVolumeSnapshotEnabled {
			certs, err := tls.LoadX509KeyPair(cfg.WebHookConfig.CertFile, cfg.WebHookConfig.KeyFile)
			if err != nil {
				log.Errorf("failed to load key pair. certFile: %q, keyFile: %q err: %v",
					cfg.WebHookConfig.CertFile, cfg.WebHookConfig.KeyFile, err)
				return err
			}
			if cfg.WebHookConfig.Port == "" {
				cfg.WebHookConfig.Port = defaultWebhookServerPort
			}
			server = &http.Server{
				Addr:              fmt.Sprintf(":%v", cfg.WebHookConfig.Port),
				TLSConfig:         newWebhookTLSConfig(ctx, certs),
				ReadHeaderTimeout: webhookReadHeaderTimeout,
				ReadTimeout:       webhookReadTimeout,
				WriteTimeout:      webhookWriteTimeout,
				IdleTimeout:       webhookIdleTimeout,
			}
			// Define http server and server handler.
			mux := http.NewServeMux()
			mux.HandleFunc("/validate", validationHandler)
			server.Handler = mux

			// Start webhook server.
			log.Debugf("Starting webhook server on port: %v", cfg.WebHookConfig.Port)
			go func() {
				if err = server.ListenAndServeTLS(cfg.WebHookConfig.CertFile, cfg.WebHookConfig.KeyFile); err != nil {
					if err == http.ErrServerClosed {
						log.Info("Webhook server stopped")
					} else {
						log.Fatalf("failed to listen and serve webhook server. err: %v", err)
					}
				}
			}()
			log.Info("Webhook server started")
			watchConfigChange(enableWebhookClientCertVerification)
			<-stopCh
			return nil
		}
	}
	return logger.LogNewError(log, "can't start webhook. no features are enabled which requires webhook")
}

// restartWebhookServer stops the webhook server and start webhook using
// updated config.
func restartWebhookServer(ctx context.Context, enableWebhookClientCertVerification bool) error {
	log := logger.GetLogger(ctx)
	cfg, err := getWebHookConfig(ctx)
	if err != nil {
		log.Errorf("failed to get webhook config. err: %v", err)
	}
	log.Debugf("Webhook config: %v", cfg)
	log.Info("Shutting down webhook server gracefully...")
	err = server.Shutdown(context.Background())
	if err != nil {
		log.Errorf("failed to get shutdown webhook server. err: %v", err)
		return err
	}
	log.Info("Restarting webhook server...")
	return StartWebhookServer(ctx, enableWebhookClientCertVerification)
}

// validationHandler is the handler for webhook http multiplexer to help
// validate resources. Depending on the URL validation of AdmissionReview
// will be redirected to appropriate validation function.
func validationHandler(w http.ResponseWriter, r *http.Request) {
	var body []byte
	ctx, log := logger.GetNewContextWithLogger()
	if r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, maxAdmissionReviewBodyBytes)
		data, err := io.ReadAll(r.Body)
		if err != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				log.Errorf("request body exceeds the limit of %d bytes", maxBytesErr.Limit)
				http.Error(w, fmt.Sprintf("request body exceeds the limit of %d bytes", maxBytesErr.Limit),
					http.StatusRequestEntityTooLarge)
				return
			}
		} else {
			body = data
		}
	}
	if len(body) == 0 {
		log.Error("received empty request body")
		http.Error(w, "received empty request body", http.StatusBadRequest)
		return
	}
	log.Debugf("Received request")
	// Verify the content type is accurate.
	contentType := r.Header.Get("Content-Type")
	if contentType != "application/json" {
		log.Errorf("content-Type=%s, expect application/json", contentType)
		http.Error(w, "invalid Content-Type, expect `application/json`", http.StatusUnsupportedMediaType)
		return
	}

	var admissionResponse *admissionv1.AdmissionResponse
	ar := admissionv1.AdmissionReview{}
	codecs := serializer.NewCodecFactory(runtime.NewScheme())
	deserializer := codecs.UniversalDeserializer()
	if _, _, err := deserializer.Decode(body, nil, &ar); err != nil {
		log.Errorf("Can't decode body: %v", err)
		admissionResponse = &admissionv1.AdmissionResponse{
			Result: &metav1.Status{
				Message: err.Error(),
			},
		}
	} else {
		if r.URL.Path == "/validate" {
			log.Debugf("request URL path is /validate")
			log.Debugf("admissionReview: name=%q namespace=%q kind=%q operation=%q",
				ar.Request.Name, ar.Request.Namespace, ar.Request.Kind.Kind, ar.Request.Operation)
			switch ar.Request.Kind.Kind {
			case "StorageClass":
				admissionResponse = validateStorageClass(ctx, &ar)
			case "PersistentVolumeClaim":
				admissionResponse = validatePVC(ctx, ar.Request)
			case "PersistentVolume":
				admissionResponse = validatePv(ctx, ar.Request)
			default:
				log.Infof("Skipping validation for resource type: %q", ar.Request.Kind.Kind)
				admissionResponse = &admissionv1.AdmissionResponse{
					Allowed: true,
				}
			}
			log.Debugf("admissionResponse: %+v", admissionResponse)
		}
	}
	admissionReview := admissionv1.AdmissionReview{}
	admissionReview.APIVersion = "admission.k8s.io/v1"
	admissionReview.Kind = "AdmissionReview"
	if admissionResponse != nil {
		admissionReview.Response = admissionResponse
		if ar.Request != nil {
			admissionReview.Response.UID = ar.Request.UID
		}
	}
	resp, err := json.Marshal(admissionReview)
	if err != nil {
		log.Errorf("Can't encode response: %v", err)
		http.Error(w, fmt.Sprintf("could not encode response: %v", err), http.StatusInternalServerError)
	}
	log.Debugf("Ready to write response")
	if _, err := w.Write(resp); err != nil {
		log.Errorf("Can't write response: %v", err)
		http.Error(w, fmt.Sprintf("could not write response: %v", err), http.StatusInternalServerError)
	}
}

// applyServerTLSProfile restricts the key exchange groups of a webhook server
// TLS config to those allowed by the TLS profile selected through the
// TLS_PROFILE environment variable (COMPATIBLE when unset). An invalid value
// is logged and the default profile is used.
func applyServerTLSProfile(ctx context.Context, cfg *tls.Config) {
	log := logger.GetLogger(ctx)
	profile, err := tlsprofile.ApplyServerFromEnv(cfg)
	if err != nil {
		log.Warnf("%v; using default TLS profile %q for key exchange groups", err, profile)
		return
	}
	log.Infof("webhook server TLS key exchange groups set for profile %q", profile)
}

// newWebhookTLSConfig returns the TLS configuration of the validating webhook server: the TLS 1.2
// cipher suites recommended by the Security team, a TLS 1.2 minimum, and key exchange groups
// restricted to those of the configured TLS profile.
func newWebhookTLSConfig(ctx context.Context, cert tls.Certificate) *tls.Config {
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		CipherSuites: []uint16{
			tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
		},
		MinVersion: tls.VersionTLS12,
	}
	applyServerTLSProfile(ctx, cfg)
	return cfg
}
